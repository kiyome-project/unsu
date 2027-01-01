//! gRPC checks (`checks.md` §5.3): the public health protocol, `grpc.health.v1`.

use std::future::poll_fn;

use bytes::{BufMut as _, Bytes, BytesMut};
use h2::RecvStream;
use h2::client::SendRequest;
use http::{HeaderMap, Request, Uri, Version};
use percent_encoding::percent_decode;
use tokio::time::{Instant, timeout_at};

use crate::h2ping::{ANSWER_MAX, Http2};
use crate::net::{Step, open};
use crate::out::short;
use crate::tls::Connector;
use crate::{Net, State, Status, Tls};

/// The names of the codes, by their numbers.
const CODES: [&str; 17] = [
    "OK",
    "Canceled",
    "Unknown",
    "InvalidArgument",
    "DeadlineExceeded",
    "NotFound",
    "AlreadyExists",
    "PermissionDenied",
    "ResourceExhausted",
    "FailedPrecondition",
    "Aborted",
    "OutOfRange",
    "Unimplemented",
    "Internal",
    "Unavailable",
    "DataLoss",
    "Unauthenticated",
];

/// The text of an error with one of [`CODES`], or `Code(99)`.
fn error(code: &str, why: &str) -> String {
    format!("rpc error: code = {code} desc = {why}")
}

fn unavailable(why: &str) -> String {
    error(
        "Unavailable",
        &format!("connection error: desc = \"{why}\""),
    )
}

/// Asks for the status of the service behind the first `/` of `addr`.
pub(crate) async fn run(
    net: &dyn Net,
    tls: &Connector,
    addr: &str,
    how: Option<&Tls>,
    deadline: Instant,
) -> State {
    let critical = |output| State {
        status: Status::Critical,
        output,
    };
    let status = match ask(net, tls, addr, how, deadline).await {
        Ok(1) => {
            return State {
                status: Status::Passing,
                output: format!("gRPC check {addr}: success"),
            };
        }
        Ok(status) => status,
        Err(why) => return critical(why),
    };
    let name = match status {
        0 => "UNKNOWN",
        2 => "NOT_SERVING",
        3 => "SERVICE_UNKNOWN",
        _ => &status.to_string(),
    };
    critical(format!("gRPC {addr} serving status: {name}"))
}

async fn ask(
    net: &dyn Net,
    tls: &Connector,
    addr: &str,
    how: Option<&Tls>,
    deadline: Instant,
) -> Result<i32, String> {
    let (target, service) = addr.split_once('/').unwrap_or((addr, ""));
    let not_ready = || {
        let why = "context deadline exceeded while waiting for connections to become ready";
        error("DeadlineExceeded", why)
    };
    let opened = open(net, tls, target, how, Some(b"h2"), deadline).await;
    let opened = opened.map_err(|not| match not.step {
        _ if not.is_late => not_ready(),
        Step::Dial => unavailable(&format!("transport: Error while dialing: {}", not.why)),
        Step::Tls => unavailable(&format!(
            "transport: authentication handshake failed: {}",
            not.why
        )),
    })?;
    if how.is_some() && opened.alpn.is_none() {
        // checks.md §5.3; there a note on versions of another program follows.
        let why = "credentials: cannot check peer: missing selected ALPN property";
        return Err(unavailable(&format!(
            "transport: authentication handshake failed: {why}"
        )));
    }
    let name = how.map(|t| &*t.name).filter(|n| !n.is_empty());
    let scheme = if how.is_some() { "https" } else { "http" };
    let http2 = timeout_at(deadline, Http2::new(opened)).await;
    let http2 = http2.map_err(|_| not_ready())?;
    let (mut http2, send) = http2
        .map_err(|why| unavailable(&format!("transport: failed to write client preface: {why}")))?;
    let call = call(&send, scheme, name.unwrap_or(target), service, deadline);
    let answer = timeout_at(deadline, http2.run(call)).await;
    let is_ready = http2.is_ready();
    let answer = answer.map_err(|_| {
        if is_ready {
            error("DeadlineExceeded", "context deadline exceeded")
        } else {
            not_ready()
        }
    })?;
    let status = answer.map_err(|e| match e {
        Failed::Call(why) => why,
        Failed::Http2(e) => {
            let why = http2.why(&e);
            if is_ready {
                error("Unavailable", &format!("error reading from server: {why}"))
            } else {
                // checks.md §5.3: without the address
                let why = why.rsplit(": read: ").next().unwrap_or(&why);
                unavailable(&format!("error reading server preface: {why}"))
            }
        }
    })?;
    http2.close(send, deadline).await;
    Ok(status)
}

/// Why a call has no status of a service.
enum Failed {
    /// The whole text
    Call(String),
    Http2(h2::Error),
}

impl From<h2::Error> for Failed {
    fn from(e: h2::Error) -> Self {
        Self::Http2(e)
    }
}

async fn call(
    send: &SendRequest<Bytes>,
    scheme: &str,
    name: &str,
    service: &str,
    deadline: Instant,
) -> Result<i32, Failed> {
    let failed = |code, why: &str| Failed::Call(error(code, why));
    let mut send = send.clone().ready().await?;
    let uri = Uri::builder()
        .scheme(scheme)
        .authority(name)
        .path_and_query("/grpc.health.v1.Health/Check")
        .build();
    // unsu text
    let uri = uri.map_err(|e| failed("Internal", &format!("the name of the server: {e}")))?;
    let request = Request::post(uri)
        .version(Version::HTTP_2)
        .header("content-type", "application/grpc")
        .header(
            "user-agent",
            concat!("grpc-unsu/", env!("CARGO_PKG_VERSION")),
        )
        .header("te", "trailers")
        .header("grpc-timeout", timeout(deadline))
        .body(());
    let request = request.map_err(|e| failed("Internal", &e.to_string()))?;
    let (answer, mut body) = send.send_request(request, false)?;
    body.send_data(message(service), true)?;
    let (head, mut body) = answer.await?.into_parts();
    let bytes = read(&mut body).await?;
    let trailers = body.trailers().await?;
    // An answer without a body has them in its header.
    let trailers = trailers.as_ref().unwrap_or(&head.headers);
    match code(trailers) {
        Some(0) => {}
        Some(code) => {
            let name = usize::try_from(code).ok().and_then(|c| CODES.get(c));
            let name = name.map_or_else(|| format!("Code({code})"), |n| (*n).to_owned());
            let why = trailers
                .get("grpc-message")
                .map(http::HeaderValue::as_bytes);
            let why = percent_decode(why.unwrap_or_default()).decode_utf8_lossy();
            return Err(failed(&name, short(&why)));
        }
        // unsu text, as are those that follow, but for the first
        None => {
            let why = format!("no status of gRPC, and {} of HTTP", head.status);
            return Err(failed("Unknown", &why));
        }
    }
    if bytes.is_empty() {
        // checks.md §5.3
        let why =
            "cardinality violation: received no response message from non-server-streaming RPC";
        return Err(failed("Internal", why));
    }
    serving(&bytes).ok_or_else(|| failed("Internal", "the answer is no HealthCheckResponse"))
}

fn code(trailers: &HeaderMap) -> Option<u32> {
    trailers.get("grpc-status")?.to_str().ok()?.parse().ok()
}

/// The whole body, up to [`ANSWER_MAX`].
async fn read(body: &mut RecvStream) -> Result<Bytes, Failed> {
    let mut all = BytesMut::new();
    while let Some(part) = poll_fn(|cx| body.poll_data(cx)).await {
        let part = part?;
        all.extend_from_slice(&part);
        if all.len() >= ANSWER_MAX as usize {
            // unsu text
            let why = "the answer is too long";
            return Err(Failed::Call(error("ResourceExhausted", why)));
        }
    }
    Ok(all.freeze())
}

/// What is left until `deadline`, as the header `grpc-timeout` has it: at most eight digits and a unit.
fn timeout(deadline: Instant) -> String {
    let left = deadline.saturating_duration_since(Instant::now());
    for (number, unit) in [(left.as_micros(), 'u'), (left.as_millis(), 'm')] {
        if number < 100_000_000 {
            return format!("{number}{unit}");
        }
    }
    format!("{}S", left.as_secs().min(99_999_999))
}

/// `HealthCheckRequest` with its frame: field 1 is the service, a text.
fn message(service: &str) -> Bytes {
    let mut message = BytesMut::new();
    if !service.is_empty() {
        message.put_u8(1 << 3 | 2);
        let mut rest = service.len();
        while rest > 0x7f {
            message.put_u8(0x80 | u8::try_from(rest & 0x7f).unwrap_or_default());
            rest >>= 7;
        }
        message.put_u8(u8::try_from(rest).unwrap_or_default());
        message.put_slice(service.as_bytes());
    }
    let mut framed = BytesMut::with_capacity(5 + message.len());
    // Not compressed
    framed.put_u8(0);
    framed.put_u32(u32::try_from(message.len()).unwrap_or_default());
    framed.put_slice(&message);
    framed.freeze()
}

/// The status in one framed `HealthCheckResponse`: field 1, a number; `None` if it is none.
fn serving(framed: &[u8]) -> Option<i32> {
    let (head, mut rest) = framed.split_at_checked(5)?;
    let (flag, length) = head.split_first()?;
    let length = u32::from_be_bytes(length.try_into().ok()?);
    if *flag != 0 || usize::try_from(length).ok()? != rest.len() {
        return None;
    }
    let mut status = 0;
    while !rest.is_empty() {
        let field = varint(&mut rest)?;
        // Those that this version does not know are left out.
        match field & 7 {
            0 => {
                let value = varint(&mut rest)?;
                if field >> 3 == 1 {
                    // A number of 32 bits, whose sign is in all 64.
                    #[allow(clippy::cast_possible_truncation)]
                    let value = value as i32;
                    status = value;
                }
            }
            1 => rest = rest.get(8..)?,
            2 => {
                let length = varint(&mut rest)?;
                rest = rest.get(usize::try_from(length).ok()?..)?;
            }
            5 => rest = rest.get(4..)?,
            _ => return None,
        }
    }
    Some(status)
}

fn varint(rest: &mut &[u8]) -> Option<u64> {
    let mut number = 0;
    for shift in (0..64).step_by(7) {
        let (byte, more) = rest.split_first()?;
        *rest = more;
        number |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(number);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    // req: CHK-001 (checks.md §5.3)
    #[test]
    fn the_messages_of_the_health_protocol() {
        assert_eq!(&*message(""), b"\0\0\0\0\0");
        assert_eq!(&*message("g-1"), b"\0\0\0\0\x05\x0a\x03g-1");
        for (length, bytes) in [(127, &[0x7f][..]), (128, &[0x80, 1]), (300, &[0xac, 2])] {
            let name = "x".repeat(length);
            let head = &message(&name)[5..];
            assert_eq!(head, [&[0x0a], bytes, name.as_bytes()].concat());
        }
        let framed = |message: &[u8]| {
            let length = u8::try_from(message.len()).unwrap();
            [&[0, 0, 0, 0, length], message].concat()
        };
        for (message, status) in [
            (&b""[..], Some(0)),
            (b"\x08\x01", Some(1)),
            (b"\x08\x01\x08\x02", Some(2)),
            (b"\x08\xac\x02", Some(300)),
            // -1
            (b"\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01", Some(-1)),
            // Fields 2 to 5 of every kind before it
            (b"\x10\x07\x19--------\x22\x02--\x2d----\x08\x01", Some(1)),
            (b"\x08", None),
            (b"\x08\x80", None),
            (b"\x22\x03--", None),
            (b"\x19-------", None),
            (b"\x2d---", None),
            // A group, and a number that has no end
            (b"\x0b", None),
            (&[0xff; 12], None),
        ] {
            assert_eq!(serving(&framed(message)), status, "{message:x?}");
        }
        for bad in [
            &b"\0\0\0\0"[..],
            b"\x01\0\0\0\0",
            b"\0\0\0\0\x01",
            b"\0\0\0\0\0\0",
        ] {
            assert_eq!(serving(bad), None);
        }
    }

    // req: CHK-001 (checks.md §5.3)
    #[tokio::test(start_paused = true)]
    async fn the_time_that_is_left() {
        for (micros, text) in [
            (0, "0u"),
            (1_999_079, "1999079u"),
            (99_999_999, "99999999u"),
            (100_000_000, "100000m"),
            (99_999_999_999, "99999999m"),
            (100_000_000_000, "100000S"),
        ] {
            let deadline = Instant::now() + Duration::from_micros(micros);
            assert_eq!(timeout(deadline), text);
        }
        // Later than that
        assert_eq!(timeout(Instant::now()), "0u");
    }
}
