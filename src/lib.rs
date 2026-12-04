//! How the oriel desktop's services talk on their sockets, both ends of
//! it. Each service has a socket of its own,
//! `$XDG_RUNTIME_DIR/oriel/<name>.sock`, and speaks as the compositor's
//! own socket does: lines of JSON, a request `{"id": …, "do": "…", …}`
//! answered by one line with `ok` or with `err`, which has a `code`
//! (`bad-request`, `not-found` or `failed`) and a `message`; and after
//! `subscribe` a stream of events `{"event": "…", …}`, starting with how
//! things are. `id` can be anything and comes back as it was. Each
//! request is answered before the next on the same connection is read.
//!
//! There is no broker: to find a service is to connect to its socket,
//! and `hello`, which every service answers the same way (it is answered
//! here, in [`server`]), says what it is. Whether one is there at all is
//! for systemd to say.
//!
//! [`server`] (the `server` feature) is the end that listens, on tokio;
//! [`client`] the end that connects, with nothing but the standard
//! library, so that it fits into whatever loop a program has.

pub mod client;
mod lines;
#[cfg(feature = "server")]
pub mod server;

use std::fmt;
use std::path::PathBuf;

use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

/// The most one line may be, either way.
pub const MAX_LINE: usize = 1024 * 1024;

/// Where a service's socket is: what `variable` says, or else
/// `$XDG_RUNTIME_DIR/oriel/<name>.sock`.
pub fn socket_path(name: &str, variable: &str) -> Option<PathBuf> {
    if let Some(path) = std::env::var_os(variable) {
        return Some(path.into());
    }
    let runtime = PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
    Some(runtime.join("oriel").join(format!("{name}.sock")))
}

/// What kind of refusal an `err` is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Code {
    /// The request makes no sense: not JSON, not known, a field wrong.
    BadRequest,
    /// What it is about is not there.
    NotFound,
    /// It made sense, and still did not work.
    Failed,
}

impl Code {
    pub fn as_str(self) -> &'static str {
        match self {
            Code::BadRequest => "bad-request",
            Code::NotFound => "not-found",
            Code::Failed => "failed",
        }
    }

    /// Reads one; a code that is not known is taken as `failed`.
    pub fn parse(code: &str) -> Self {
        match code {
            "bad-request" => Code::BadRequest,
            "not-found" => Code::NotFound,
            _ => Code::Failed,
        }
    }
}

/// Why a request did not work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: Code,
    pub message: String,
}

impl Refusal {
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self {
            code: Code::BadRequest,
            message: message.into(),
        }
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self {
            code: Code::NotFound,
            message: message.into(),
        }
    }

    pub fn failed(message: impl Into<String>) -> Self {
        Self {
            code: Code::Failed,
            message: message.into(),
        }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "{}: {}", self.code.as_str(), self.message)
    }
}

impl std::error::Error for Refusal {}

/// Takes a request apart: its `id`, to be handed back even when the rest
/// makes no sense, and the rest, which has to be an object.
fn split(line: &str) -> (Option<Value>, Result<Map<String, Value>, Refusal>) {
    let value: Value = match serde_json::from_str(line) {
        Ok(value) => value,
        Err(error) => return (None, Err(Refusal::bad_request(error.to_string()))),
    };
    let Value::Object(mut object) = value else {
        return (None, Err(Refusal::bad_request("a request is an object")));
    };
    (object.remove("id"), Ok(object))
}

/// Reads a request into what a service knows, `R`: as a rule an enum
/// with `#[serde(tag = "do", rename_all = "kebab-case",
/// deny_unknown_fields)]`, so that a field that is not known is an
/// error and mistakes show.
pub fn parse<R: DeserializeOwned>(line: &str) -> (Option<Value>, Result<R, Refusal>) {
    let (id, object) = split(line);
    let request = object.and_then(|object| {
        serde_json::from_value(Value::Object(object))
            .map_err(|error| Refusal::bad_request(error.to_string()))
    });
    (id, request)
}

/// An answer, as it is written.
pub fn answer(id: Option<Value>, result: Result<Value, Refusal>) -> String {
    let mut reply = match result {
        Ok(value) => json!({ "ok": value }),
        Err(Refusal { code, message }) => {
            json!({ "err": { "code": code.as_str(), "message": message } })
        }
    };
    if let Some(id) = id {
        reply["id"] = id;
    }
    reply.to_string()
}

/// An event called `name`, with the fields of `fields` (an object, or
/// `null` for none).
pub fn event(name: &str, fields: Value) -> Value {
    let mut event = match fields {
        Value::Object(fields) => fields,
        _ => Map::new(),
    };
    event.insert("event".into(), name.into());
    Value::Object(event)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    #[serde(tag = "do", rename_all = "kebab-case", deny_unknown_fields)]
    enum Request {
        Stop { cast: u64 },
        Status {},
    }

    #[test]
    fn requests_are_read_with_their_id_apart() {
        let (id, request) = parse::<Request>(r#"{"id": 3, "do": "stop", "cast": 9}"#);
        assert_eq!(id, Some(json!(3)));
        assert!(matches!(request, Ok(Request::Stop { cast: 9 })));
    }

    #[test]
    fn what_is_not_known_is_refused_with_the_id_kept() {
        for line in [
            r#"{"id": "a", "do": "status", "extra": 1}"#,
            r#"{"id": "a", "do": "fly"}"#,
            r#"{"id": "a", "do": "stop"}"#,
        ] {
            let (id, request) = parse::<Request>(line);
            assert_eq!(id, Some(json!("a")), "{line}");
            assert_eq!(request.unwrap_err().code, Code::BadRequest, "{line}");
        }
        for line in ["[1]", "not json"] {
            let (id, request) = parse::<Request>(line);
            assert_eq!(id, None);
            assert_eq!(request.unwrap_err().code, Code::BadRequest, "{line}");
        }
    }

    #[test]
    fn answers_carry_the_id_back() {
        assert_eq!(
            answer(Some(json!(7)), Ok(json!(null))),
            r#"{"id":7,"ok":null}"#
        );
        let refused: Value =
            serde_json::from_str(&answer(None, Err(Refusal::not_found("no such cast")))).unwrap();
        assert_eq!(
            refused,
            json!({ "err": { "code": "not-found", "message": "no such cast" } })
        );
    }

    #[test]
    fn events_are_named_beside_their_fields() {
        assert_eq!(
            event("changed", json!({ "on": true })),
            json!({ "event": "changed", "on": true })
        );
        assert_eq!(event("ready", Value::Null), json!({ "event": "ready" }));
    }
}
