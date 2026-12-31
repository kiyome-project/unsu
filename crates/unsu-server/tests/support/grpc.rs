//! An `h2` client that dials `0x08` itself (`rpc.md` §8.2), and a reader of the streams of
//! `Subscribe`.

#![allow(dead_code)] // each test crate uses a different part

use bytes::{Bytes, BytesMut};
use h2::client::SendRequest;
use http::{HeaderMap, Request, StatusCode};
use tokio::io::AsyncWriteExt as _;
use unsu_rpc::subscribe::{Event, Message as _, SUBSCRIBE, SubscribeRequest};

use crate::support::{Cluster, Result, addr, host, wait_until};

/// rpc.md §9.14: the success reply's one gRPC message, `success` true.
const SUCCESS: [u8; 7] = [0, 0, 0, 0, 2, 0x08, 0x01];

/// An h2 connection to host `i`'s `0x08`.
pub async fn connect(i: usize) -> Result<SendRequest<Bytes>> {
    let mut io = turmoil::net::TcpStream::connect(addr(i)).await?;
    // rpc.md §8.2: the type byte, then HTTP/2 with prior knowledge.
    io.write_all(&[0x08]).await?;
    let (send, conn) = h2::client::handshake(io).await?;
    tokio::spawn(conn);
    Ok(send)
}

/// What came back on a call's stream.
#[derive(Debug)]
pub struct Answer {
    pub status: StatusCode,
    pub headers: HeaderMap,
    /// The DATA frames' payloads.
    pub data: Vec<Bytes>,
    /// `None` for a trailers-only reply.
    pub trailers: Option<HeaderMap>,
}

impl Answer {
    /// `grpc-status` and `grpc-message`, from the trailers or a trailers-only reply.
    pub fn grpc(&self) -> (String, String) {
        let h = self.trailers.as_ref().unwrap_or(&self.headers);
        let text = |k: &str| h.get(k).map(|v| v.to_str().unwrap().to_owned()).unwrap();
        (text("grpc-status"), text("grpc-message"))
    }

    /// Asserts a trailers-only reply (ruling M4c-Q138) of `status` and `message`.
    pub fn refused(&self, status: &str, message: &str) {
        assert_eq!(self.status, StatusCode::OK);
        assert_eq!(self.headers["content-type"], "application/grpc");
        assert!(self.data.is_empty() && self.trailers.is_none(), "{self:?}");
        assert_eq!(self.grpc(), (status.to_owned(), message.to_owned()));
    }

    /// Asserts the success reply of rpc.md §9.14.
    pub fn succeeded(&self) {
        assert_eq!(self.status, StatusCode::OK);
        assert_eq!(self.headers["content-type"], "application/grpc");
        assert_eq!(self.data, [Bytes::from_static(&SUCCESS)]);
        assert_eq!(self.grpc(), ("0".to_owned(), String::new()));
    }
}

/// Sends `body` to `path` on `send`, with `:authority` `authority`.
pub async fn send_call(
    send: &mut SendRequest<Bytes>,
    authority: &str,
    path: &str,
    body: Vec<u8>,
) -> Result<(h2::client::ResponseFuture, h2::SendStream<Bytes>)> {
    let request = Request::post(format!("http://{authority}{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(())?;
    let mut ready = send.clone().ready().await?;
    let (response, mut stream) = ready.send_request(request, false)?;
    // One that is refused before the message is out takes it no more, but has its answer.
    drop(stream.send_data(Bytes::from(body), true));
    Ok((response, stream))
}

/// Reads a call's reply to its end.
pub async fn answer(response: h2::client::ResponseFuture) -> Result<Answer> {
    let (head, mut body) = response.await?.into_parts();
    let mut a = Answer {
        status: head.status,
        headers: head.headers,
        data: Vec::new(),
        trailers: None,
    };
    if body.is_end_stream() {
        return Ok(a);
    }
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        body.flow_control().release_capacity(chunk.len())?;
        a.data.push(chunk);
    }
    a.trailers = body.trailers().await?;
    Ok(a)
}

/// One call on a new connection to host `i`.
pub async fn call(i: usize, path: &str, body: Vec<u8>) -> Result<Answer> {
    let mut send = connect(i).await?;
    let (response, _stream) = send_call(&mut send, &host(i), path, body).await?;
    answer(response).await
}

/// Starts the cluster and waits until every server knows the leader; returns it.
pub async fn up(c: &Cluster) -> Result<usize> {
    c.started().await?;
    let leader = c.wait_leader(&c.all()).await?;
    c.converged(&c.all()).await?;
    wait_until("every server to know the leader", || {
        c.all()
            .iter()
            .all(|i| c.server(*i).and_then(|s| s.leader_addr()) == Some(addr(leader)))
    })
    .await?;
    Ok(leader)
}

/// `payload` as a gRPC message (rpc.md §8.2).
pub fn framed(payload: &[u8]) -> Vec<u8> {
    let len = u32::try_from(payload.len()).unwrap().to_be_bytes();
    [&[0][..], &len, payload].concat()
}

/// A subscription that runs.
pub struct Stream {
    body: h2::RecvStream,
    /// What came of the next message.
    read: BytesMut,
    /// Whether what is read is given back to the window.
    pub reads: bool,
    /// What was not.
    kept: usize,
    pub send: h2::SendStream<Bytes>,
}

/// `grpc-status` and `grpc-message`.
pub type Status = (String, String);

impl Stream {
    /// Subscribes on `send`.
    pub async fn open(
        send: &mut SendRequest<Bytes>,
        request: &SubscribeRequest,
    ) -> Result<std::result::Result<Self, Status>> {
        let body = framed(&request.encode_to_vec());
        let (response, send) = send_call(send, "s", SUBSCRIBE, body).await?;
        let (head, body) = response.await?.into_parts();
        let a = Answer {
            status: head.status,
            headers: head.headers,
            data: Vec::new(),
            trailers: None,
        };
        assert_eq!(a.status, StatusCode::OK);
        assert_eq!(a.headers["content-type"], "application/grpc");
        Ok(if body.is_end_stream() {
            Err(a.grpc())
        } else {
            Ok(Self {
                body,
                read: BytesMut::new(),
                reads: true,
                kept: 0,
                send,
            })
        })
    }

    /// The next message, or the end of the stream.
    pub async fn next(&mut self) -> Result<std::result::Result<Event, Status>> {
        loop {
            if let Some(len) = self.read.get(1..5) {
                let end = 5 + u32::from_be_bytes(len.try_into()?) as usize;
                if self.read.len() >= end {
                    assert_eq!(self.read[0], 0);
                    let message = self.read.split_to(end);
                    return Ok(Ok(Event::decode(&message[5..])?));
                }
            }
            let Some(chunk) = self.body.data().await else {
                let end = self.body.trailers().await?.ok_or("no trailers")?;
                let text = |k: &str| end[k].to_str().unwrap().to_owned();
                return Ok(Err((text("grpc-status"), text("grpc-message"))));
            };
            let chunk = chunk?;
            self.kept += chunk.len();
            if self.reads {
                self.read_again()?;
            }
            self.read.extend_from_slice(&chunk);
        }
    }

    /// Gives what was read back to the window, now and from now on.
    pub fn read_again(&mut self) -> Result {
        self.reads = true;
        let kept = std::mem::take(&mut self.kept);
        Ok(self.body.flow_control().release_capacity(kept)?)
    }
}

/// The request for the service `name` as an agent sends it (rpc.md §9.18).
pub fn service(name: &str) -> SubscribeRequest {
    SubscribeRequest {
        topic: 1,
        datacenter: "dc1".into(),
        one: Some(unsu_rpc::subscribe::Named { key: name.into() }),
        ..SubscribeRequest::default()
    }
}

const B3: &str = include_str!("../../../../fixtures/server/m9/logs/b3-1.txt");

/// The end that §11.3 of agent.md has for this, with the text from its log.
fn recorded_end(code: &str, about: &str) -> Status {
    let (_, text) = B3
        .split_once(&format!("\"grpc-status\": \"{code}\""))
        .unwrap();
    let (_, text) = text.split_once("\"grpc-message\": \"").unwrap();
    let (text, _) = text.split_once('"').unwrap();
    assert!(text.contains(about), "{text}");
    (code.to_owned(), text.to_owned())
}

/// The end of a stream when the state was replaced.
pub fn restored() -> Status {
    recorded_end("10", "reset")
}

/// The end of a stream when the server stops.
pub fn stopped() -> Status {
    recorded_end("2", "shutting down")
}
