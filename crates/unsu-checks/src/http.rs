//! HTTP checks (`checks.md` §3).

use std::future::poll_fn;
use std::io::{self, Write as _};
use std::pin::Pin;

use bytes::Bytes;
use flate2::write::MultiGzDecoder;
use http_body_util::Full;
use hyper::body::{Body as _, Incoming};
use hyper::client::conn::http1::{Builder, Connection};
use hyper::header::{
    ACCEPT, ACCEPT_ENCODING, AUTHORIZATION, CONNECTION, CONTENT_ENCODING, CONTENT_LENGTH,
    CONTENT_TYPE, HOST, HeaderMap, HeaderName, HeaderValue, LOCATION, REFERER, TRANSFER_ENCODING,
    USER_AGENT,
};
use hyper::http::uri::PathAndQuery;
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};
use tokio::time::{Instant, timeout_at};

use crate::net::{Seen, beside, dial};
use crate::out::{Tail, hides_a_password, masked, short};
use crate::tls::{Connector, tls_error};
use crate::{Net, Plan, Probe, State, Status, Stream, Tls};

/// How many redirects are followed (`checks.md` §3.1).
const REDIRECTS: usize = 10;

/// The most of an answer's header (ruling M11-Q13).
const HEADER_MAX: usize = 64 << 10;

/// The most of a body that is read, unpacked (ruling M11-Q13).
const BODY_MAX: u64 = 16 << 20;

/// What cannot stand in the first line of a request.
const NOT_IN_A_PATH: &AsciiSet = &CONTROLS.add(b' ').add(b'"').add(b'<').add(b'>').add(b'`');

/// What a run asks, as its plan has it.
struct Ask<'a> {
    method: &'a str,
    header: &'a [(String, Vec<String>)],
    body: &'a str,
    redirects: bool,
    tls: &'a Tls,
}

/// One run of `plan`, an HTTP check, with at most `most` bytes of the body.
pub(crate) async fn run(
    net: &dyn Net,
    tls: &Connector,
    plan: &Plan,
    most: usize,
    deadline: Instant,
) -> State {
    let critical = |output| State {
        status: Status::Critical,
        output,
    };
    let Probe::Http {
        url,
        method,
        header,
        body,
        redirects,
        tls: how,
    } = &plan.probe
    else {
        return critical(String::new());
    };
    let ask = Ask {
        method: if method.is_empty() { "GET" } else { method },
        header,
        body,
        redirects: *redirects,
        tls: how,
    };
    // The URL that is asked now, for the text of a timeout.
    let mut now = String::new();
    let answer = timeout_at(deadline, ask.head(net, tls, url, &mut now)).await;
    let answer = answer.unwrap_or_else(|_| {
        let late = "context deadline exceeded (Client.Timeout exceeded while awaiting headers)";
        Err(ask.failed(&now, late))
    });
    let mut answer = match answer {
        Ok(answer) => answer,
        Err(why) => return critical(why),
    };
    let body = answer.body(most, deadline).await;
    let status = answer.response.status();
    let reason = answer.response.extensions();
    let reason = match reason.get::<hyper::ext::ReasonPhrase>() {
        Some(reason) => String::from_utf8_lossy(reason.as_bytes()),
        None => status.canonical_reason().unwrap_or_default().into(),
    };
    State {
        status: match status {
            _ if status.is_success() => Status::Passing,
            StatusCode::TOO_MANY_REQUESTS => Status::Warning,
            _ => Status::Critical,
        },
        output: format!(
            "HTTP {} {}: {} {}{} Output: {body}",
            ask.method,
            masked(url, true),
            status.as_u16(),
            short(&reason),
            answer.note,
        ),
    }
}

impl Ask<'_> {
    /// `Get "URL": why`
    fn failed(&self, url: &str, why: &str) -> String {
        let mut method = self.method.to_ascii_lowercase();
        if let Some(first) = method.get_mut(..1) {
            first.make_ascii_uppercase();
        }
        format!("{method} {url:?}: {why}")
    }

    /// The header of the answer, behind all redirects.
    async fn head(
        &self,
        net: &dyn Net,
        tls: &Connector,
        url: &str,
        now: &mut String,
    ) -> Result<Answer, String> {
        // checks.md §3.1: without the URL
        let bad_method = |_| format!("net/http: invalid method {:?}", self.method);
        let mut method = Method::from_bytes(self.method.as_bytes()).map_err(bad_method)?;
        let mut url = url.to_owned();
        let mut target = Target::parse(&url)?;
        *now = masked(&url, target.check().is_ok());
        target.check().map_err(|why| self.failed(now, &why))?;
        let headers = own_headers(self.header).map_err(|why| self.failed(now, &why));
        let mut headers = headers?;
        if let Some(user) = target.user.take()
            && !headers.contains_key(AUTHORIZATION)
        {
            headers.insert(AUTHORIZATION, user);
        }
        let mut body = Bytes::copy_from_slice(self.body.as_bytes());
        // Whether all requests went to the host of the definition.
        let mut is_home = true;
        for followed in 0..=REDIRECTS {
            let failed = |why: String| self.failed(now, &why);
            let request = target.request(&method, &headers, body.clone());
            let request = request.map_err(failed)?;
            let answer = Answer::to(request, net, tls, self.tls, is_home, &target).await;
            let mut answer = answer.map_err(failed)?;
            let status = answer.response.status();
            let is_redirect = matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308);
            let to = answer.response.headers().get(LOCATION);
            let to = to.filter(|_| is_redirect && self.redirects);
            let Some(to) = to else {
                return Ok(answer);
            };
            let to = String::from_utf8_lossy(to.as_bytes()).into_owned();
            if followed == REDIRECTS {
                let why = format!("stopped after {REDIRECTS} redirects");
                return Err(self.failed(short(&masked(&to, false)), &why));
            }
            // unsu text
            let nowhere = |_| {
                let to = masked(&to, false);
                self.failed(
                    now,
                    &format!("a redirect to {:?}, which is no URL", short(&to)),
                )
            };
            let base = url::Url::parse(&url).map_err(nowhere)?;
            let joined = String::from(base.join(&to).map_err(nowhere)?);
            let next_target = Target::parse(&joined);
            // `join` leaves out a port that is the default.
            let is_good =
                next_target.as_ref().is_ok_and(|t| t.check().is_ok()) && !hides_a_password(&to);
            short(&masked(&joined, is_good)).clone_into(now);
            let mut next_target = next_target?;
            next_target.check().map_err(|why| self.failed(now, &why))?;

            let is_same = next_target.is_same_host(&target);
            if status.as_u16() >= 307 && !body.is_empty() && !is_same {
                // unsu text
                answer.note = " (not followed: the body would go to another host)";
                return Ok(answer);
            }
            is_home &= is_same;
            if !is_same {
                // Any of the others can be a secret, whatever its name; they do not come back, not even at
                // the first host (ruling M11-Q12).
                let stays = |name: &HeaderName| {
                    *name == USER_AGENT || name.as_str().split('-').next() == Some("accept")
                };
                let names: Vec<_> = headers.keys().filter(|n| !stays(n)).cloned().collect();
                for name in names {
                    headers.remove(name);
                }
            }
            if let Some(user) = next_target.user.take()
                && !headers.contains_key(AUTHORIZATION)
            {
                headers.insert(AUTHORIZATION, user);
            }
            headers.remove(REFERER);
            // It has the whole URL, and that can have a secret in its query.
            if is_same {
                headers.insert(REFERER, target.referer()?);
            }
            // RFC 9110 §15.4; checks.md §3.1 has it for POST and 302.
            if status.as_u16() < 307 {
                if method != Method::HEAD {
                    method = Method::GET;
                }
                body = Bytes::new();
                // `events.md` §3.3: what it says is gone with the body.
                headers.remove(CONTENT_TYPE);
            }
            (url, target) = (joined, next_target);
        }
        Err(String::new())
    }
}

/// The headers of a definition, and those that each request has. The names have no case: hyper sends them
/// as `X-Lower`.
fn own_headers(header: &[(String, Vec<String>)]) -> Result<HeaderMap, String> {
    let mut all = HeaderMap::new();
    let value = HeaderValue::from_static;
    all.insert(USER_AGENT, value("Consul Health Check"));
    all.insert(ACCEPT, value("text/plain, text/*, */*"));
    for (name, values) in header {
        let bad_name = |_| format!("net/http: invalid header field name {:?}", short(name));
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(bad_name)?;
        // How long the body is, only this request knows.
        if [CONTENT_LENGTH, TRANSFER_ENCODING].contains(&name) {
            continue;
        }
        let is_one = [HOST, USER_AGENT, ACCEPT].contains(&name);
        for (i, value) in values.iter().enumerate() {
            // unsu text: the value is not shown
            let bad_value = |_| format!("the header {name} has an invalid value");
            let value = HeaderValue::from_bytes(value.as_bytes()).map_err(bad_value)?;
            match i {
                0 if is_one && value.is_empty() => break,
                0 if is_one => {
                    all.insert(&name, value);
                }
                _ => {
                    all.append(&name, value);
                }
            }
        }
    }
    Ok(all)
}

/// Where a URL leads.
struct Target {
    is_tls: bool,
    /// Without the brackets of IPv6.
    host: String,
    port: u16,
    /// Host and port as they were written.
    authority: String,
    /// What the user and the password of the URL say, for `Authorization`.
    user: Option<HeaderValue>,
    /// With the query, as it was written.
    path: String,
}

impl Target {
    /// Takes `url` apart, or says why that does not go; [`Target::check`] says the rest. An address of IPv6
    /// cannot have a zone here.
    fn parse(url: &str) -> Result<Self, String> {
        let bad = |why: &str| Err(format!("parse {:?}: {why}", masked(url, false)));
        let whole = url.split('#').next().unwrap_or_default();
        let (scheme, rest) = whole.split_once(':').unwrap_or(("", whole));
        let is_scheme = scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c));
        if whole.contains(':') && !is_scheme && !scheme.contains(['/', '?']) {
            return bad("first path segment in URL cannot contain colon");
        }
        let scheme = if is_scheme { scheme } else { "" };
        let rest = rest.strip_prefix("//").unwrap_or_default();
        let end = rest.find(['/', '?']).unwrap_or(rest.len());
        let (authority, path) = rest.split_at_checked(end).unwrap_or((rest, ""));
        let (user, authority) = match authority.rsplit_once('@') {
            Some((user, host)) => (Some(user), host),
            None => (None, authority),
        };
        let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
            let Some((host, port)) = rest.split_once(']') else {
                return bad("missing ']' in host");
            };
            (host, port)
        } else {
            let end = authority.find(':').unwrap_or(authority.len());
            authority.split_at_checked(end).unwrap_or((authority, ""))
        };
        let is_tls = scheme.eq_ignore_ascii_case("https");
        let port = match port.strip_prefix(':') {
            None if !port.is_empty() => None,
            None | Some("") => Some(if is_tls { 443 } else { 80 }),
            // `parse` takes a sign.
            Some(port) if port.starts_with('+') => None,
            Some(port) => port.parse().ok(),
        };
        let Some(port) = port else {
            // unsu text, as is the next one; they do not show what may be a part of a password
            return bad("invalid port after host");
        };
        let is_plain = |c: char| c.is_ascii_graphic() && !"\"%<>\\^`{|}".contains(c);
        if !authority.chars().all(is_plain) {
            return bad("invalid character in host name");
        }
        let path = utf8_percent_encode(path, NOT_IN_A_PATH);
        let mut target = Self {
            is_tls,
            host: host.to_owned(),
            port,
            authority: authority.to_owned(),
            user: user.and_then(basic),
            path: path.to_string(),
        };
        if !target.path.starts_with('/') {
            target.path.insert(0, '/');
        }
        if !is_tls && !scheme.eq_ignore_ascii_case("http") {
            // Read by `check`: no host has a space.
            target.host = format!(" {}", scheme.to_ascii_lowercase());
        }
        Ok(target)
    }

    /// Why it cannot be asked.
    fn check(&self) -> Result<(), String> {
        if let Some(scheme) = self.host.strip_prefix(' ') {
            return Err(format!("unsupported protocol scheme {:?}", short(scheme)));
        }
        if self.host.is_empty() {
            return Err("http: no Host in request URL".to_owned());
        }
        Ok(())
    }

    /// Whether what is a secret of `other` is one here too: scheme, host and port are the same.
    fn is_same_host(&self, other: &Self) -> bool {
        self.is_tls == other.is_tls
            && self.port == other.port
            && self.host.eq_ignore_ascii_case(&other.host)
    }

    /// Its URL without the user.
    fn referer(&self) -> Result<HeaderValue, String> {
        let scheme = if self.is_tls { "https" } else { "http" };
        let url = format!("{scheme}://{}{}", self.authority, self.path);
        HeaderValue::try_from(url).map_err(|e| e.to_string())
    }

    /// `own` has the headers of the definition.
    fn request(
        &self,
        method: &Method,
        own: &HeaderMap,
        body: Bytes,
    ) -> Result<Request<Full<Bytes>>, String> {
        let error = |e: &dyn std::fmt::Display| e.to_string();
        let path = PathAndQuery::try_from(self.path.as_str()).map_err(|e| error(&e))?;
        let mut all = HeaderMap::with_capacity(own.len() + 5);
        let host = match own.get(HOST) {
            Some(host) => host.clone(),
            None => HeaderValue::from_str(&self.authority).map_err(|e| error(&e))?,
        };
        all.insert(HOST, host);
        for value in own.get_all(USER_AGENT) {
            all.append(USER_AGENT, value.clone());
        }
        // RFC 9110 §8.6
        let has_body = [Method::POST, Method::PUT, Method::PATCH].contains(method);
        if has_body || !body.is_empty() {
            all.insert(CONTENT_LENGTH, body.len().into());
        }
        for (name, value) in own {
            if ![HOST, USER_AGENT].contains(name) {
                all.append(name, value.clone());
            }
        }
        if method != Method::HEAD && !own.contains_key(ACCEPT_ENCODING) {
            all.insert(ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        }
        all.append(CONNECTION, HeaderValue::from_static("close"));
        let mut request = Request::new(Full::new(body));
        *request.method_mut() = method.clone();
        *request.uri_mut() = Uri::from(path);
        *request.headers_mut() = all;
        Ok(request)
    }
}

/// `Authorization` for `user:password` as a URL has them (RFC 7617).
fn basic(user: &str) -> Option<HeaderValue> {
    let (name, password) = user.split_once(':').unwrap_or((user, ""));
    let mut both: Vec<u8> = percent_decode_str(name).collect();
    both.push(b':');
    both.extend(percent_decode_str(password));
    let mut value = HeaderValue::try_from(format!("Basic {}", base64(&both))).ok()?;
    value.set_sensitive(true);
    Some(value)
}

/// RFC 4648 §4
fn base64(bytes: &[u8]) -> String {
    let letter = |n: u32| {
        let n = u8::try_from(n & 63).unwrap_or_default();
        char::from(match n {
            0..26 => b'A' + n,
            26..52 => b'a' + n - 26,
            52..62 => b'0' + n - 52,
            62 => b'+',
            _ => b'/',
        })
    };
    let mut text = String::new();
    for three in bytes.chunks(3) {
        let byte = |i| u32::from(three.get(i).copied().unwrap_or_default());
        let all = byte(0) << 16 | byte(1) << 8 | byte(2);
        text.extend([letter(all >> 18), letter(all >> 12)]);
        text.push(if three.len() > 1 {
            letter(all >> 6)
        } else {
            '='
        });
        text.push(if three.len() > 2 { letter(all) } else { '=' });
    }
    text
}

type Conn = Connection<TokioIo<Seen>, Full<Bytes>>;

/// An answer whose header is there. The connection lives in it: dropped, it is closed.
pub(crate) struct Answer {
    pub(crate) response: Response<Incoming>,
    /// Why it is the result and no redirect.
    note: &'static str,
    conn: Pin<Box<Conn>>,
    /// How the connection ended.
    over: Option<hyper::Result<()>>,
}

impl Answer {
    /// Sends `request` to `target`.
    async fn to(
        request: Request<Full<Bytes>>,
        net: &dyn Net,
        tls: &Connector,
        how: &Tls,
        is_own: bool,
        target: &Target,
    ) -> Result<Self, String> {
        let host = if target.host.contains(':') {
            format!("[{}]:{}", target.host, target.port)
        } else {
            format!("{}:{}", target.host, target.port)
        };
        let tcp = dial(net, &host).await?;
        let peer = tcp.peer;
        let stream: Box<dyn Stream> = if target.is_tls {
            Box::new(
                tls.connect(how, &target.host, Some(b"http/1.1"), is_own, tcp)
                    .await?,
            )
        } else {
            tcp.stream
        };
        // An error without TLS has the same words with it.
        Self::on(stream, request, |e| tls_error(peer, e)).await
    }

    /// Sends `request` on `stream`; `io` has the words for an error of that.
    pub(crate) async fn on(
        stream: Box<dyn Stream>,
        request: Request<Full<Bytes>>,
        io: impl Fn(&io::Error) -> String,
    ) -> Result<Self, String> {
        let (seen, first) = Seen::new(stream);
        let mut builder = Builder::new();
        builder
            .title_case_headers(true)
            .max_buf_size(HEADER_MAX)
            .max_header_size(HEADER_MAX)
            .max_headers(HEADER_MAX / 64);
        let handshake = builder.handshake(TokioIo::new(seen)).await;
        let (mut sender, conn) = handshake.map_err(|e| e.to_string())?;
        let (mut conn, mut over) = (Box::pin(conn), None);
        let response = beside(&mut conn, &mut over, sender.send_request(request)).await;
        let response = response.map_err(|e| {
            let source = std::error::Error::source(&e);
            if let Some(e) = source.and_then(|e| e.downcast_ref::<io::Error>()) {
                return io(e);
            }
            let first = first.get();
            match (e.is_incomplete_message(), first.is_empty()) {
                // Closed, in the header
                (true, false) => "unexpected EOF".to_owned(),
                (_, true) => "EOF".to_owned(),
                (false, false) => malformed(&first),
            }
        })?;
        Ok(Self {
            response,
            note: "",
            conn,
            over,
        })
    }

    /// The end of the body, as far as it comes until `deadline`: a body that hangs changes nothing (ruling
    /// M11-Q7), and one that is not what it says neither.
    async fn body(&mut self, max: usize, deadline: Instant) -> String {
        let asked = self.response.headers().get(CONTENT_ENCODING);
        let is_gzip = asked.is_some_and(|e| e.as_bytes().eq_ignore_ascii_case(b"gzip"));
        let mut plain = Limited(Tail::new(max));
        let mut gzip = MultiGzDecoder::new(Limited(Tail::new(max)));
        // In small parts: each can be a thousand times as long when it is unpacked.
        let read = self.each(1024, |part| {
            if is_gzip {
                gzip.write_all(part).is_ok()
            } else {
                plain.write_all(part).is_ok()
            }
        });
        // What came until then counts.
        let _ = timeout_at(deadline, read).await;
        if is_gzip {
            let _ = gzip.try_finish();
            std::mem::swap(gzip.get_mut(), &mut plain);
        }
        plain.0.finish()
    }

    /// Gives the body to `take`, at most `size` bytes at a time, until that is `false`. Whether that was the
    /// whole body.
    pub(crate) async fn each(&mut self, size: usize, mut take: impl FnMut(&[u8]) -> bool) -> bool {
        let incoming = self.response.body_mut();
        beside(&mut self.conn, &mut self.over, async {
            while let Some(frame) = poll_fn(|cx| Pin::new(&mut *incoming).poll_frame(cx)).await {
                let Ok(frame) = frame else {
                    return false;
                };
                let Ok(data) = frame.into_data() else {
                    continue;
                };
                for part in data.chunks(size) {
                    tokio::task::consume_budget().await;
                    if !take(part) {
                        return false;
                    }
                }
            }
            true
        })
        .await
    }
}

/// What a check says of an answer that is none (`checks.md` §3.2), by its first bytes.
fn malformed(first: &[u8]) -> String {
    let broken = "net/http: HTTP/1.x transport connection broken:";
    let line = first.split(|b| *b == b'\n').next().unwrap_or_default();
    let line = String::from_utf8_lossy(line.trim_ascii_end());
    let mut words = line.splitn(3, ' ');
    let version = words.next().unwrap_or_default();
    match words.next() {
        Some(code) if version.starts_with("HTTP/") => {
            if code.len() == 3 && code.bytes().all(|b| b.is_ascii_digit()) {
                // unsu text
                format!("{broken} malformed or too large header")
            } else {
                format!("{broken} malformed HTTP status code {code:?}")
            }
        }
        _ => format!("{broken} malformed HTTP response {line:?}"),
    }
}

/// Takes no more than [`BODY_MAX`].
struct Limited(Tail);

impl io::Write for Limited {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let room = BODY_MAX.saturating_sub(self.0.total());
        let room = usize::try_from(room).unwrap_or(usize::MAX).min(bytes.len());
        self.0.push(bytes.get(..room).unwrap_or_default());
        // 0 is an error to who wants to write more.
        Ok(room)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
