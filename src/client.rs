//! The end that connects, with nothing but the standard library.
//!
//! A [`Client`] is one connection, which does not block: a program puts
//! its fd into whatever it polls, and calls [`Client::dispatch`] when
//! there is something to read (and, while [`Client::wants_write`], when
//! it can write). [`Client::call`] is for command lines, which have
//! nothing else to wait for.
//!
//! What to do when the service goes away is left to the program: as a
//! rule, go on as if nothing had been said, and connect again a little
//! later, asking anew for what it asked before. A service that is not
//! there should never keep a program from working.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::lines::Lines;
use crate::{Code, Refusal};

/// What comes from a service.
#[derive(Debug, Clone, PartialEq)]
pub enum Incoming {
    /// The answer to a request, by the number [`Client::send`] gave it.
    Answer {
        id: u64,
        result: Result<Value, Refusal>,
    },
    /// Something that happened, after `subscribe`: the whole line,
    /// `event` included.
    Event(Value),
}

/// One connection to a service.
pub struct Client {
    stream: UnixStream,
    lines: Lines,
    /// What is still to be written.
    out: Vec<u8>,
    next: u64,
    /// What came in while [`Client::call`] waited for its answer.
    kept: VecDeque<Incoming>,
    closed: bool,
}

impl Client {
    pub fn connect(path: &Path) -> io::Result<Self> {
        let stream = UnixStream::connect(path)?;
        stream.set_nonblocking(true)?;
        Ok(Self {
            stream,
            lines: Lines::default(),
            out: Vec::new(),
            next: 1,
            kept: VecDeque::new(),
            closed: false,
        })
    }

    /// Sends a request, an object with `do`, and gives the number its
    /// answer will come back with. It is written as far as it can be
    /// without waiting; the rest goes with the next [`Client::dispatch`].
    pub fn send(&mut self, mut request: Value) -> io::Result<u64> {
        let Some(object) = request.as_object_mut() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a request is an object",
            ));
        };
        let id = self.next;
        self.next += 1;
        object.insert("id".into(), id.into());
        self.out.extend_from_slice(request.to_string().as_bytes());
        self.out.push(b'\n');
        self.flush()?;
        Ok(id)
    }

    /// Whether there is still something to write, for which to wait
    /// until the socket can take it.
    pub fn wants_write(&self) -> bool {
        !self.out.is_empty()
    }

    fn flush(&mut self) -> io::Result<()> {
        while !self.out.is_empty() {
            match self.stream.write(&self.out) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => {
                    self.out.drain(..written);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Writes what it can, and reads what has come. Once the service has
    /// gone, and all it said is given, it is
    /// [`io::ErrorKind::UnexpectedEof`].
    pub fn dispatch(&mut self) -> io::Result<Vec<Incoming>> {
        let mut incoming: Vec<Incoming> = self.kept.drain(..).collect();
        if !self.closed {
            self.flush()?;
        }
        let mut chunk = [0; 16 * 1024];
        while !self.closed {
            match self.stream.read(&mut chunk) {
                Ok(0) => {
                    self.closed = true;
                    break;
                }
                Ok(read) => self.lines.push(&chunk[..read]),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
            self.take(&mut incoming)?;
        }
        self.take(&mut incoming)?;
        if self.closed && incoming.is_empty() {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(incoming)
    }

    /// Takes the whole lines that have come.
    fn take(&mut self, incoming: &mut Vec<Incoming>) -> io::Result<()> {
        while let Some(line) = self.lines.next()? {
            if !line.trim().is_empty() {
                incoming.push(read(&line)?);
            }
        }
        Ok(())
    }

    /// Sends a request and waits, at most `timeout`, for its answer.
    /// What else comes meanwhile is kept for [`Client::dispatch`].
    pub fn call(
        &mut self,
        request: Value,
        timeout: Duration,
    ) -> io::Result<Result<Value, Refusal>> {
        let id = self.send(request)?;
        let until = Instant::now() + timeout;
        if self.wants_write() {
            // A request longer than the socket takes at once is written
            // to the end before waiting for its answer.
            self.stream.set_nonblocking(false)?;
            self.stream.set_write_timeout(Some(timeout))?;
            let written = self.stream.write_all(&self.out);
            self.stream.set_nonblocking(true)?;
            written?;
            self.out.clear();
        }
        loop {
            let incoming = self.dispatch()?;
            let mut answer = None;
            for each in incoming {
                match each {
                    Incoming::Answer {
                        id: answered,
                        result,
                    } if answered == id => answer = Some(result),
                    other => self.kept.push_back(other),
                }
            }
            if let Some(answer) = answer {
                return Ok(answer);
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(io::ErrorKind::TimedOut.into());
            }
            self.wait(Some(left))?;
        }
    }

    /// Waits until something comes, or `timeout` has passed (`None`:
    /// for as long as it takes), for a program with no loop of its own
    /// to put the fd in; then [`Client::dispatch`] gives it.
    pub fn wait(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        if self.closed {
            return Ok(());
        }
        // Reading with the socket blocking for that long is waiting
        // without a poll of one's own; what is read is kept as it would
        // be by `dispatch`.
        self.stream.set_nonblocking(false)?;
        self.stream
            .set_read_timeout(timeout.map(|timeout| timeout.max(Duration::from_millis(1))))?;
        let mut chunk = [0; 16 * 1024];
        let waited = self.stream.read(&mut chunk);
        self.stream.set_nonblocking(true)?;
        match waited {
            Ok(0) => {
                self.closed = true;
                Ok(())
            }
            Ok(read) => {
                self.lines.push(&chunk[..read]);
                Ok(())
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

impl AsFd for Client {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.stream.as_fd()
    }
}

/// Reads one line from a service.
fn read(line: &str) -> io::Result<Incoming> {
    let invalid = |why: &str| io::Error::new(io::ErrorKind::InvalidData, why.to_string());
    let value: Value = serde_json::from_str(line).map_err(|error| invalid(&error.to_string()))?;
    let Value::Object(mut object) = value else {
        return Err(invalid("a line from a service is an object"));
    };
    if object.contains_key("event") {
        return Ok(Incoming::Event(Value::Object(object)));
    }
    let id = object
        .get("id")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid("an answer without the id it was asked with"))?;
    let result = if let Some(ok) = object.remove("ok") {
        Ok(ok)
    } else if let Some(err) = object.get("err") {
        let text = |field| err.get(field).and_then(Value::as_str).unwrap_or_default();
        Err(Refusal {
            code: Code::parse(text("code")),
            message: text("message").to_string(),
        })
    } else {
        return Err(invalid("an answer with neither `ok` nor `err`"));
    };
    Ok(Incoming::Answer { id, result })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn lines_are_read_as_answers_and_events() {
        assert_eq!(
            read(r#"{"id": 2, "ok": [1]}"#).unwrap(),
            Incoming::Answer {
                id: 2,
                result: Ok(json!([1]))
            }
        );
        assert_eq!(
            read(r#"{"id": 3, "err": {"code": "not-found", "message": "gone"}}"#).unwrap(),
            Incoming::Answer {
                id: 3,
                result: Err(Refusal::not_found("gone"))
            }
        );
        assert_eq!(
            read(r#"{"event": "changed", "on": true}"#).unwrap(),
            Incoming::Event(json!({ "event": "changed", "on": true }))
        );
        for line in ["[]", r#"{"ok": 1}"#, r#"{"id": 1}"#, "nonsense"] {
            assert!(read(line).is_err(), "{line}");
        }
    }
}
