//! The end that listens, on tokio.
//!
//! [`serve`] takes connections and reads their requests; each comes to
//! the service as an [`Asked`], over a channel of the service's own, so
//! that one task of the service can hold everything it knows. A
//! connection is two tasks, one reading and one writing, and there are
//! never more than [`Limits::connections`] of them. The service writes
//! answers and events into what the writing one sends, and never waits
//! for it: one that falls [`Limits::backlog`] lines behind is let go.
//!
//! `hello` is answered here, the same for every service, without the
//! service seeing it.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Semaphore, mpsc, oneshot};

use crate::lines::Lines;
use crate::{Refusal, answer, split};

/// What `hello` answers.
#[derive(Debug, Clone, Copy)]
pub struct Service {
    /// The program's name, `oriel-record` say.
    pub name: &'static str,
    /// Which version of what the socket speaks; a new one when old
    /// clients would be misled.
    pub protocol: u32,
    /// The program's own version, `env!("CARGO_PKG_VERSION")`.
    pub version: &'static str,
}

/// How much one service takes on.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// How many connections there may be at once; the next waits.
    pub connections: usize,
    /// How many lines one connection may fall behind before it is let go.
    pub backlog: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 16,
            backlog: 256,
        }
    }
}

/// Makes the socket, readable by the user alone, unless one is in use.
/// A socket nothing answers on is what a service that died left behind,
/// and is put aside. `who` names the service, for the error.
pub async fn listen(path: &Path, who: &str) -> io::Result<UnixListener> {
    use std::os::unix::fs::PermissionsExt;

    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if UnixStream::connect(path).await.is_ok() {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            format!("another {who} is running"),
        ));
    }
    let _ = std::fs::remove_file(path);
    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

/// A request on its way to the service, and how to answer it.
pub struct Asked<R> {
    pub request: R,
    pub reply: Reply,
}

/// Where a request's answer goes. It is answered once; one dropped
/// unanswered is answered `failed`, so that a client is never left
/// waiting. Until it is answered, nothing more is read from the
/// connection.
pub struct Reply {
    id: Option<Value>,
    lines: mpsc::Sender<String>,
    done: Option<oneshot::Sender<()>>,
}

impl Reply {
    fn send(&mut self, result: Result<Value, Refusal>) -> bool {
        let sent = self.lines.try_send(answer(self.id.take(), result)).is_ok();
        if let Some(done) = self.done.take() {
            let _ = done.send(());
        }
        sent
    }

    pub fn answer(mut self, result: Result<Value, Refusal>) {
        self.send(result);
    }

    /// Answers `null` to `subscribe`, then says how things are, `now`,
    /// and gives back what tells it what happens from then on; `None`
    /// when the connection could not take that much.
    pub fn subscribe(mut self, now: impl IntoIterator<Item = Value>) -> Option<Subscriber> {
        if !self.send(Ok(Value::Null)) {
            return None;
        }
        for event in now {
            self.lines.try_send(event.to_string()).ok()?;
        }
        Some(Subscriber(self.lines.clone()))
    }
}

impl Drop for Reply {
    fn drop(&mut self) {
        if self.done.is_some() {
            self.send(Err(Refusal::failed("the request was not answered")));
        }
    }
}

/// A connection that is told what happens.
pub struct Subscriber(mpsc::Sender<String>);

impl Subscriber {
    /// One that writes its events as lines into `lines`, as a
    /// connection's writing task would: for a service's own tests, which
    /// read them there without a socket.
    pub fn new(lines: mpsc::Sender<String>) -> Self {
        Self(lines)
    }

    /// Tells it an event; `false` once it is gone or has fallen too far
    /// behind, and it should be let go.
    pub fn tell(&self, event: &Value) -> bool {
        self.0.try_send(event.to_string()).is_ok()
    }

    pub fn is_gone(&self) -> bool {
        self.0.is_closed()
    }
}

/// The connections that are told what happens, each with what it asked
/// to hear, `T`. Who cannot take an event is let go: the service never
/// waits for them.
pub struct Listeners<T = ()>(Vec<(Subscriber, T)>);

impl<T> Default for Listeners<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T> Listeners<T> {
    pub fn add(&mut self, subscriber: Subscriber, wants: T) {
        self.0.push((subscriber, wants));
    }

    /// Tells every one the same event.
    pub fn tell(&mut self, event: &Value) {
        let line = event.to_string();
        self.0
            .retain(|(subscriber, _)| subscriber.0.try_send(line.clone()).is_ok());
    }

    /// Tells each what `event` makes of what it asked to hear, if
    /// anything.
    pub fn tell_each(&mut self, mut event: impl FnMut(&T) -> Option<Value>) {
        self.0.retain(|(subscriber, wants)| match event(wants) {
            Some(event) => subscriber.tell(&event),
            None => !subscriber.is_gone(),
        });
    }

    /// Whether anyone listens, as far as is known.
    pub fn any(&mut self) -> bool {
        self.0.retain(|(subscriber, _)| !subscriber.is_gone());
        !self.0.is_empty()
    }
}

/// Takes connections for as long as the service runs, or until `inputs`
/// is closed. Each request goes to the service as what `wrap` makes of
/// it, so that it can share a channel with what else the service hears.
pub async fn serve<R, T, F>(
    listener: UnixListener,
    service: Service,
    limits: Limits,
    inputs: mpsc::Sender<T>,
    wrap: F,
) where
    R: DeserializeOwned + Send + 'static,
    T: Send + 'static,
    F: Fn(Asked<R>) -> T + Clone + Send + 'static,
{
    let room = Arc::new(Semaphore::new(limits.connections));
    loop {
        let Ok(place) = room.clone().acquire_owned().await else {
            return;
        };
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            () = inputs.closed() => return,
        };
        let Ok((stream, _)) = accepted else {
            return;
        };
        let connection = Connection {
            service,
            backlog: limits.backlog,
            inputs: inputs.clone(),
            wrap: wrap.clone(),
        };
        tokio::spawn(async move {
            connection.run::<R>(stream).await;
            drop(place);
        });
    }
}

struct Connection<T, F> {
    service: Service,
    backlog: usize,
    inputs: mpsc::Sender<T>,
    wrap: F,
}

impl<T, F> Connection<T, F> {
    async fn run<R>(self, stream: UnixStream)
    where
        R: DeserializeOwned,
        F: Fn(Asked<R>) -> T,
    {
        let (mut reader, writer) = stream.into_split();
        let (lines, waiting) = mpsc::channel(self.backlog);
        let mut writing = tokio::spawn(write_all(writer, waiting));

        let mut framing = Lines::default();
        let mut chunk = vec![0; 16 * 1024];
        loop {
            let line = match framing.next() {
                Err(_) => break,
                Ok(Some(line)) => line,
                Ok(None) => match reader.read(&mut chunk).await {
                    Ok(0) | Err(_) => match framing.rest() {
                        Some(line) => line,
                        None => break,
                    },
                    Ok(read) => {
                        framing.push(&chunk[..read]);
                        continue;
                    }
                },
            };
            if line.trim().is_empty() {
                continue;
            }
            let (id, request) = self.read::<R>(&line);
            let request = match request {
                Ok(request) => request,
                Err(result) => {
                    if lines.send(answer(id, result)).await.is_err() {
                        break;
                    }
                    continue;
                }
            };
            let (done, answered) = oneshot::channel();
            let reply = Reply {
                id,
                lines: lines.clone(),
                done: Some(done),
            };
            let asked = (self.wrap)(Asked { request, reply });
            if self.inputs.send(asked).await.is_err() || answered.await.is_err() {
                break;
            }
        }
        // What is still to be written is, for a moment: the service may
        // hold on to the connection for its events, and then nothing
        // else ends it.
        drop(lines);
        let _ = tokio::time::timeout(Duration::from_secs(1), &mut writing).await;
        writing.abort();
    }

    /// Reads a request for the service, or else what to answer at once:
    /// a refusal, or what `hello` says.
    fn read<R: DeserializeOwned>(
        &self,
        line: &str,
    ) -> (Option<Value>, Result<R, Result<Value, Refusal>>) {
        let (id, object) = split(line);
        let mut object = match object {
            Ok(object) => object,
            Err(refusal) => return (id, Err(Err(refusal))),
        };
        if object.get("do").and_then(Value::as_str) == Some("hello") {
            object.remove("do");
            let result = match object.keys().next() {
                Some(field) => Err(Refusal::bad_request(format!("unknown field `{field}`"))),
                None => Ok(json!({
                    "service": self.service.name,
                    "protocol": self.service.protocol,
                    "version": self.service.version,
                })),
            };
            return (id, Err(result));
        }
        let request = serde_json::from_value(Value::Object(object))
            .map_err(|error| Err(Refusal::bad_request(error.to_string())));
        (id, request)
    }
}

async fn write_all(mut writer: OwnedWriteHalf, mut lines: mpsc::Receiver<String>) {
    while let Some(mut line) = lines.recv().await {
        line.push('\n');
        if writer.write_all(line.as_bytes()).await.is_err() {
            return;
        }
    }
}
