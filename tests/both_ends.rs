//! A made-up service on the server end, talked to by the client end.

use std::path::PathBuf;
use std::time::Duration;

use oriel_ipc::client::{Client, Incoming};
use oriel_ipc::server::{self, Asked, Limits, Listeners, Service};
use oriel_ipc::{Code, Refusal, event};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;

#[derive(Debug, Deserialize)]
#[serde(tag = "do", rename_all = "kebab-case", deny_unknown_fields)]
enum Request {
    Subscribe {},
    Count {},
    Add { by: i64 },
    Forget {},
}

const SERVICE: Service = Service {
    name: "counter",
    protocol: 1,
    version: "0.0.0",
};

/// The service: one number, told to those who listen when it changes.
async fn counter(mut asked: mpsc::Receiver<Asked<Request>>) {
    let mut count = 0;
    let mut listeners = Listeners::<()>::default();
    while let Some(Asked { request, reply }) = asked.recv().await {
        match request {
            Request::Subscribe {} => {
                if let Some(subscriber) =
                    reply.subscribe([event("count", json!({ "count": count }))])
                {
                    listeners.add(subscriber, ());
                }
            }
            Request::Count {} => reply.answer(Ok(json!(count))),
            Request::Add { by: 0 } => reply.answer(Err(Refusal::bad_request("nothing to add"))),
            Request::Add { by } => {
                count += by;
                reply.answer(Ok(Value::Null));
                listeners.tell(&event("count", json!({ "count": count })));
            }
            Request::Forget {} => drop(reply),
        }
    }
}

/// Starts the service on a thread of its own, and gives its socket.
fn start(name: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}.sock"));
    let ready = std::sync::mpsc::channel();
    let at = path.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = server::listen(&at, "counter").await.unwrap();
            let (inputs, asked) = mpsc::channel(4);
            tokio::spawn(server::serve(
                listener,
                SERVICE,
                Limits::default(),
                inputs,
                |asked| asked,
            ));
            ready.0.send(()).unwrap();
            counter(asked).await;
        });
    });
    ready.1.recv().unwrap();
    path
}

const WAIT: Duration = Duration::from_secs(5);

#[test]
fn hello_is_answered_for_every_service() {
    let path = start("hello");
    let mut client = Client::connect(&path).unwrap();
    let hello = client
        .call(json!({ "do": "hello" }), WAIT)
        .unwrap()
        .unwrap();
    assert_eq!(
        hello,
        json!({ "service": "counter", "protocol": 1, "version": "0.0.0" })
    );
    let refused = client
        .call(json!({ "do": "hello", "who": 1 }), WAIT)
        .unwrap();
    assert_eq!(refused.unwrap_err().code, Code::BadRequest);
}

#[test]
fn requests_are_answered_and_refused() {
    let path = start("answers");
    let mut client = Client::connect(&path).unwrap();
    assert_eq!(
        client.call(json!({ "do": "add", "by": 2 }), WAIT).unwrap(),
        Ok(Value::Null)
    );
    assert_eq!(
        client.call(json!({ "do": "count" }), WAIT).unwrap(),
        Ok(json!(2))
    );
    for request in [
        json!({ "do": "add", "by": 0 }),
        json!({ "do": "add" }),
        json!({ "do": "count", "extra": true }),
        json!({ "do": "fly" }),
    ] {
        let refused = client.call(request.clone(), WAIT).unwrap();
        assert_eq!(refused.unwrap_err().code, Code::BadRequest, "{request}");
    }
    // One the service drops without answering is answered all the same,
    // and the connection goes on.
    let forgotten = client.call(json!({ "do": "forget" }), WAIT).unwrap();
    assert_eq!(forgotten.unwrap_err().code, Code::Failed);
    assert_eq!(
        client.call(json!({ "do": "count" }), WAIT).unwrap(),
        Ok(json!(2))
    );
}

#[test]
fn subscribers_hear_how_things_are_and_then_what_changes() {
    let path = start("events");
    let mut listening = Client::connect(&path).unwrap();
    let mut changing = Client::connect(&path).unwrap();
    assert_eq!(
        listening.call(json!({ "do": "subscribe" }), WAIT).unwrap(),
        Ok(Value::Null)
    );
    changing
        .call(json!({ "do": "add", "by": 5 }), WAIT)
        .unwrap()
        .unwrap();
    // The count it heard after subscribing, and then the new one; `call`
    // keeps what comes while it waits, for `dispatch`.
    listening
        .call(json!({ "do": "count" }), WAIT)
        .unwrap()
        .unwrap();
    let events: Vec<Incoming> = listening.dispatch().unwrap();
    assert_eq!(
        events,
        vec![
            Incoming::Event(json!({ "event": "count", "count": 0 })),
            Incoming::Event(json!({ "event": "count", "count": 5 })),
        ]
    );
}

#[test]
fn a_second_service_on_the_same_socket_is_refused() {
    let path = start("twice");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let error = runtime
        .block_on(server::listen(&path, "counter"))
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
}

#[test]
fn a_client_hears_when_the_service_is_gone() {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("gone.sock");
    let _ = std::fs::remove_file(&path);
    let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
    let mut client = Client::connect(&path).unwrap();
    let (stream, _) = listener.accept().unwrap();
    drop(stream);
    let error = client.call(json!({ "do": "count" }), WAIT).unwrap_err();
    assert!(
        matches!(
            error.kind(),
            std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::BrokenPipe
        ),
        "{error}"
    );
}
