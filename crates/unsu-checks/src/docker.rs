//! Docker checks (`checks.md` §7; rulings M11-Q1, M11-Q12), by the public Engine API.

use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::sync::{Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use http_body_util::Full;
use hyper::header::{CONTENT_TYPE, HOST, HeaderValue};
use hyper::{Method, Request, StatusCode};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::Value;
use tokio::net::UnixStream;
use tokio::time::{Instant, timeout_at};

use crate::http::Answer;
use crate::net::{dial, lost};
use crate::out::{Tail, captured, masked, short, system, timed_out};
use crate::{Net, OUTPUT_MAX, Plan, State, Status, Stream};

/// What of a name goes into a path as it is (RFC 3986 §2.3).
const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// The most runs that are remembered beyond their timeout.
const OLD: usize = 1024;

/// The most of an answer that is no output.
const JSON_MAX: usize = 64 << 10;

/// Who answers at `DOCKER_HOST`.
pub(crate) struct Docker {
    host: String,
    /// Docker cannot end what it has started. These runs were not over at their timeout: the hash of what is
    /// asked, and the exec that Docker knows.
    old: Mutex<Vec<(u64, String)>>,
}

/// Why a run has no code.
enum Failed {
    /// What the check says.
    Why(String),
    /// The run before this one goes on.
    StillRuns,
}

impl Docker {
    /// Empty is the default.
    pub(crate) fn new(host: &str) -> Self {
        let host = if host.is_empty() {
            "unix:///var/run/docker.sock"
        } else {
            host
        };
        Self {
            host: host.trim_end_matches('/').to_owned(),
            old: Mutex::default(),
        }
    }

    fn old(&self) -> MutexGuard<'_, Vec<(u64, String)>> {
        self.old.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) async fn run(
        &self,
        net: &dyn Net,
        container: &str,
        args: &[String],
        plan: &Plan,
        deadline: Instant,
    ) -> State {
        let mut hasher = DefaultHasher::new();
        // With the timeout: the time of another check says nothing about this one.
        (container, args, plan.timeout).hash(&mut hasher);
        let key = hasher.finish();
        // checks.md §7: `OutputMaxSize` has no effect.
        let mut tail = Tail::new(OUTPUT_MAX);
        let mut exec = None;
        let work = self.exec(net, container, args, key, &mut exec, &mut tail);
        let code = timeout_at(deadline, work).await;
        if !matches!(code, Ok(Ok(_)))
            && let Some(exec) = exec
        {
            let mut old = self.old();
            if old.len() >= OLD {
                old.remove(0);
            }
            old.push((key, exec));
        }
        let (status, output) = match code {
            Ok(Ok(0)) => (Status::Passing, captured(tail)),
            Ok(Ok(1)) => (Status::Warning, captured(tail)),
            Ok(Ok(_)) => (Status::Critical, captured(tail)),
            Ok(Err(Failed::Why(why))) => (Status::Critical, why),
            Ok(Err(Failed::StillRuns)) => {
                let late = timed_out(plan.timeout, tail);
                // unsu text
                let why = format!("{late} (the program of an earlier run has not ended)");
                (Status::Critical, why)
            }
            Err(_) => (Status::Critical, timed_out(plan.timeout, tail)),
        };
        State { status, output }
    }

    /// The code of the program. `exec` is there while Docker may have one that runs.
    async fn exec(
        &self,
        net: &dyn Net,
        container: &str,
        args: &[String],
        key: u64,
        exec: &mut Option<String>,
        tail: &mut Tail,
    ) -> Result<i64, Failed> {
        let old = {
            // Out of the list, so that an equal check does not ask for the same one and start another beside this.
            let mut old = self.old();
            let at = old.iter().position(|o| o.0 == key);
            at.map(|i| old.remove(i).1)
        };
        if let Some(id) = old {
            // `run` puts it back, unless it is over.
            let id = exec.insert(id);
            if self.inspect(net, id).await?.is_some_and(|now| runs(&now)) {
                return Err(Failed::StillRuns);
            }
            *exec = None;
        }

        let shown = short(container);
        // A path of `.` or `..` is another one.
        if ["", ".", ".."].contains(&container) {
            return Err(unknown(shown));
        }
        let what = format!("create exec failed for container {shown}");
        let args = serde_json::to_string(args).map_err(|e| Failed::Why(e.to_string()))?;
        let body = format!(
            r#"{{"AttachStdin":false,"AttachStdout":true,"AttachStderr":true,"Tty":false,"Cmd":{args}}}"#
        );
        let id = utf8_percent_encode(container, SEGMENT);
        let path = format!("/containers/{id}/exec");
        let mut answer = self.ask(net, &path, Some(body), &what).await?;
        match answer.response.status() {
            StatusCode::CREATED => {}
            // checks.md §7
            StatusCode::NOT_FOUND => return Err(unknown(shown)),
            StatusCode::CONFLICT => {
                return Err(Failed::Why(format!(
                    "create exec failed since container {shown} is paused or stopped"
                )));
            }
            _ => return Err(refused(&mut answer, &what).await),
        }
        let created = json(&mut answer).await;
        let id = created
            .get("Id")
            .and_then(Value::as_str)
            .filter(|id| id.len() <= 256);
        let id = id.ok_or_else(|| Failed::Why(format!("{what}: no Id in the answer")))?;
        *exec = Some(id.to_owned());

        let what = format!("start exec failed for container {shown}");
        let path = format!("/exec/{}/start", utf8_percent_encode(id, SEGMENT));
        let body = r#"{"Detach":false,"Tty":true}"#.to_owned();
        let mut answer = self.ask(net, &path, Some(body), &what).await?;
        if answer.response.status() != StatusCode::OK {
            return Err(refused(&mut answer, &what).await);
        }
        let mut frames = Frames::default();
        let take = |part: &[u8]| {
            frames.take(part, tail);
            true
        };
        if !answer.each(JSON_MAX, take).await {
            return Err(Failed::Why(format!("{what}: unexpected EOF")));
        }
        loop {
            let now = self.inspect(net, id).await?;
            // checks.md §7: `Running` does not count.
            if let Some(code) = now.as_ref().and_then(|now| now.get("ExitCode")?.as_i64()) {
                return Ok(code);
            }
            if !now.is_some_and(|now| runs(&now)) {
                let why = format!("inspect exec failed for container {shown}: no ExitCode");
                return Err(Failed::Why(why));
            }
            // It has closed its output, and goes on.
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// What Docker knows of `exec`; `None` if nothing.
    async fn inspect(&self, net: &dyn Net, exec: &str) -> Result<Option<Value>, Failed> {
        let path = format!("/exec/{}/json", utf8_percent_encode(exec, SEGMENT));
        let what = "inspect exec failed";
        let mut answer = self.ask(net, &path, None, what).await?;
        match answer.response.status() {
            StatusCode::OK => Ok(Some(json(&mut answer).await)),
            StatusCode::NOT_FOUND => Ok(None),
            _ => Err(refused(&mut answer, what).await),
        }
    }

    /// Asks for `path` on a connection of its own; a POST has a `body`.
    async fn ask(
        &self,
        net: &dyn Net,
        path: &str,
        body: Option<String>,
        what: &str,
    ) -> Result<Answer, Failed> {
        let (method, name) = match body {
            Some(_) => (Method::POST, "Post"),
            None => (Method::GET, "Get"),
        };
        let (kind, host) = self.host.split_once("://").unwrap_or_default();
        let shown = match kind {
            "unix" => utf8_percent_encode(host, SEGMENT).to_string(),
            _ => host.to_owned(),
        };
        let cut = short(path);
        let failed =
            |why: String| Failed::Why(format!("{what}: {name} \"http://{shown}{cut}\": {why}"));
        let mut request = Request::new(Full::new(Bytes::from(body.unwrap_or_default())));
        *request.uri_mut() = path.parse().map_err(|_| failed("no path".to_owned()))?;
        let headers = request.headers_mut();
        headers.insert(HOST, HeaderValue::from_static("docker"));
        if method == Method::POST {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        }
        *request.method_mut() = method;
        match kind {
            "unix" => {
                let stream = UnixStream::connect(host).await;
                let stream = stream
                    .map_err(|e| failed(format!("dial unix {host}: connect: {}", system(&e))))?;
                let io = |e: &std::io::Error| format!("read unix {host}: read: {}", system(e));
                Answer::on(Box::new(stream), request, io).await
            }
            // One with a user is none that Docker knows, and its password would be shown.
            "tcp" if !host.contains('@') => {
                let tcp = dial(net, host).await.map_err(failed)?;
                let stream: Box<dyn Stream> = tcp.stream;
                Answer::on(stream, request, |e| lost("tcp", tcp.peer, e)).await
            }
            // unsu text
            _ => {
                let host = masked(&self.host, false);
                let why = format!(
                    "DOCKER_HOST is neither unix://PATH nor tcp://HOST:PORT: {:?}",
                    short(&host)
                );
                return Err(Failed::Why(format!("{what}: {why}")));
            }
        }
        .map_err(failed)
    }
}

/// `checks.md` §7
fn unknown(container: &str) -> Failed {
    Failed::Why(format!(
        "create exec failed for unknown container {container}"
    ))
}

/// Whether an exec runs.
fn runs(exec: &Value) -> bool {
    exec.get("Running").and_then(Value::as_bool) == Some(true)
}

/// An answer that no line of the recording has, with what Docker says of it. unsu text
async fn refused(answer: &mut Answer, what: &str) -> Failed {
    let status = answer.response.status().as_u16();
    let body = json(answer).await;
    let message = short(
        body.get("message")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    );
    Failed::Why(format!("{what} with status {status}: {message}"))
}

/// The body of `answer`; `null` if it is none, or too long.
async fn json(answer: &mut Answer) -> Value {
    let mut body = Vec::new();
    let take = |part: &[u8]| {
        body.extend_from_slice(part);
        body.len() <= JSON_MAX
    };
    if !answer.each(JSON_MAX, take).await {
        return Value::Null;
    }
    serde_json::from_slice(&body).unwrap_or_default()
}

/// Takes off what Docker puts before each part of an output: the stream (0 to 2), three zeros, and the length
/// in four bytes. A container with a terminal sends none; such an output is taken as it is.
#[derive(Default)]
struct Frames {
    head: Vec<u8>,
    left: usize,
    is_raw: bool,
}

impl Frames {
    fn take(&mut self, mut bytes: &[u8], tail: &mut Tail) {
        while let Some((first, rest)) = bytes.split_first() {
            if self.is_raw {
                return tail.push(bytes);
            }
            if self.left > 0 {
                let (part, rest) = bytes.split_at(self.left.min(bytes.len()));
                tail.push(part);
                self.left -= part.len();
                bytes = rest;
                continue;
            }
            self.head.push(*first);
            bytes = rest;
            match self.head.as_slice() {
                [0..=2] | [_, 0] | [_, 0, 0] | [_, 0, 0, 0] | [_, _, _, _, _, ..] => {}
                _ => {
                    self.is_raw = true;
                    tail.push(&self.head);
                }
            }
            if let [_, _, _, _, a, b, c, d] = *self.head.as_slice() {
                self.left = u32::from_be_bytes([a, b, c, d]) as usize;
                self.head.clear();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: CHK-001 (ruling M11-Q12)
    #[test]
    fn frames_are_taken_off() {
        let whole = b"\x01\0\0\0\0\0\0\x03out\x02\0\0\0\0\0\0\0\x02\0\0\0\0\0\0\x04err\n";
        for (bytes, want) in [
            (&whole[..], "outerr\n"),
            // One that is cut, in the text and in the head
            (&whole[..whole.len() - 2], "outer"),
            (&whole[..15], "out"),
            (b"", ""),
            // With a terminal
            (b"ok\n", "ok\n"),
            (b"\x03\0\0\0\0\0\0\x01a", "\x03\0\0\0\0\0\0\x01a"),
            (b"\x01\0x\0", "\x01\0x\0"),
        ] {
            for size in 1..=bytes.len().max(1) {
                let (mut frames, mut tail) = (Frames::default(), Tail::new(100));
                for part in bytes.chunks(size) {
                    frames.take(part, &mut tail);
                }
                assert_eq!(tail.finish(), want, "in parts of {size}");
            }
        }
    }
}
