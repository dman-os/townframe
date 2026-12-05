//! XRPC over a message channel: the transport of a page (or another tab) to the node it
//! shares a browser with (docs/scratch/browser-host-design.md §1).
//!
//! A channel carries [`Up`] messages to the node and [`Down`] messages back; a browser
//! `MessagePort` pair is one, and so is any in-memory `futures` channel pair, which is how
//! this is tested natively. One request is one [`Up::Request`] with an id, followed by its body
//! as [`Up::Chunk`]s (the last has `end`; a request with no body sends one empty end chunk). The
//! answer is a [`Down::Response`] followed by [`Down::Chunk`]s the same way. A chunk is not
//! sent until the previous one of its direction was [`Ack`](Up::Ack)ed, and the receiver acks a
//! chunk when its consumer takes it, so a slow reader slows the writer instead of growing a
//! buffer. [`Up::Cancel`] drops a request on the node.
//!
//! [`client`] is the client half: a [`MessagePortTransport`], an [`HttpTransport`] that
//! `service_client_core_rs::xrpc::Xrpc` turns into the unary transport of every method, and the
//! driver future that reads the channel. Nothing here spawns: the embedder polls the driver.

use bytes::Bytes;
use futures::FutureExt;
use futures::Sink;
use futures::SinkExt;
use futures::Stream;
use futures::StreamExt;
use futures::channel::mpsc;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use http::HeaderMap;
use http::HeaderName;
use http::HeaderValue;
use http::StatusCode;
use method_core::ByteBody;
use service_client_core_rs::transport::RemoteXrpc;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

#[cfg(target_arch = "wasm32")]
pub mod web;

/// Header names and values as they cross the channel.
pub type Fields = Vec<(String, Vec<u8>)>;

/// A message from the page to the node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Up {
    Request {
        id: u64,
        method: String,
        /// Relative, as [`XrpcRequest::path`]: `xrpc/<nsid>?<query>`.
        path: String,
        headers: Fields,
    },
    Chunk {
        id: u64,
        data: Bytes,
        end: bool,
    },
    /// The page consumed a response chunk.
    Ack {
        id: u64,
    },
    /// The page no longer wants the answer: drop the request.
    Cancel {
        id: u64,
    },
}

/// A message from the node to the page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Down {
    Response {
        id: u64,
        status: u16,
        headers: Fields,
    },
    Chunk {
        id: u64,
        data: Bytes,
        end: bool,
    },
    /// The node consumed a request chunk.
    Ack {
        id: u64,
    },
    /// The request failed before or while it was answered.
    Failed {
        id: u64,
        message: String,
    },
}

pub fn fields_of(headers: &HeaderMap) -> Fields {
    headers
        .iter()
        .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
        .collect()
}

pub fn headers_of(fields: &Fields) -> Result<HeaderMap, String> {
    let mut headers = HeaderMap::new();
    for (name, value) in fields {
        headers.append(
            HeaderName::from_bytes(name.as_bytes())
                .map_err(|error| format!("header name {name:?}: {error}"))?,
            HeaderValue::from_bytes(value)
                .map_err(|error| format!("header {name:?} value: {error}"))?,
        );
    }
    Ok(headers)
}

/// What the driver does for a call.
enum Command {
    Open {
        id: u64,
        up: Up,
        head: Head,
        answer: Answer,
    },
    Send(Up),
    Cancel(u64),
}

type Head = oneshot::Sender<Result<(u16, Fields), String>>;

/// Where the driver delivers a call's body once its head arrived.
struct Answer {
    chunks: mpsc::UnboundedSender<Result<(Bytes, bool), String>>,
    acks: mpsc::UnboundedSender<()>,
}

/// An [`HttpTransport`] over a message channel. Cheap to clone; every clone shares the driver.
#[derive(Clone)]
pub struct MessagePortTransport {
    commands: mpsc::UnboundedSender<Command>,
    next: Arc<AtomicU64>,
}

/// Tells the node to drop a call whose future (or response body) was dropped before it ended.
struct CancelOnDrop {
    id: u64,
    commands: mpsc::UnboundedSender<Command>,
    ended: bool,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.ended {
            // A closed driver has no node left to tell.
            drop(self.commands.unbounded_send(Command::Cancel(self.id)));
        }
    }
}

/// The client half over the channel `(sink, stream)`. Poll the returned future for as long as
/// the transport is used; it ends when the channel does, failing every call still waiting.
pub fn client<S, R>(
    mut sink: S,
    mut stream: R,
) -> (MessagePortTransport, impl std::future::Future<Output = ()>)
where
    S: Sink<Up> + Unpin,
    R: Stream<Item = Down> + Unpin,
{
    let (commands, mut inbox) = mpsc::unbounded();
    let transport = MessagePortTransport {
        commands,
        next: Arc::default(),
    };
    let driver = async move {
        let mut calls: HashMap<u64, Answer> = HashMap::new();
        let mut heads: HashMap<u64, Head> = HashMap::new();
        loop {
            futures::select! {
                command = inbox.next().fuse() => {
                    let Some(command) = command else { break };
                    let up = match command {
                        Command::Open { id, up, head, answer } => {
                            heads.insert(id, head);
                            calls.insert(id, answer);
                            up
                        }
                        Command::Send(up) => up,
                        Command::Cancel(id) => {
                            calls.remove(&id);
                            heads.remove(&id);
                            Up::Cancel { id }
                        }
                    };
                    if sink.send(up).await.is_err() {
                        break;
                    }
                }
                down = stream.next().fuse() => {
                    let Some(down) = down else { break };
                    match down {
                        Down::Response { id, status, headers } => {
                            if let Some(head) = heads.remove(&id) {
                                drop(head.send(Ok((status, headers))));
                            }
                        }
                        Down::Chunk { id, data, end } => {
                            if let Some(call) = calls.get(&id) {
                                drop(call.chunks.unbounded_send(Ok((data, end))));
                                if end {
                                    calls.remove(&id);
                                }
                            }
                        }
                        Down::Ack { id } => {
                            if let Some(call) = calls.get(&id) {
                                drop(call.acks.unbounded_send(()));
                            }
                        }
                        Down::Failed { id, message } => {
                            if let Some(head) = heads.remove(&id) {
                                drop(head.send(Err(message.clone())));
                            }
                            if let Some(call) = calls.remove(&id) {
                                drop(call.chunks.unbounded_send(Err(message)));
                            }
                        }
                    }
                }
            }
        }
        // The channel is gone: calls still waiting fail instead of hanging.
        for (_, head) in heads {
            drop(head.send(Err("the message channel closed".to_owned())));
        }
        for (_, call) in calls {
            drop(
                call.chunks
                    .unbounded_send(Err("the message channel closed".to_owned())),
            );
        }
    };
    (transport, driver)
}

/// The transport as a [`service_client_core_rs::transport::Transport::Remote`], so a `Client<Proto>`
/// runs over the port: `Transport::remote(port)`. The transport holds only channel ends, which are
/// `Send`; the JS handles live in the driver future ([`client`], [`web`]), which the page polls
/// itself, so nothing here needs a `SendWrapper`. The wire has no streamed text frames, so a
/// subscription is refused (the trait default).
impl RemoteXrpc for MessagePortTransport {
    fn send(
        &self,
        request: XrpcRequest,
    ) -> BoxFuture<'_, Result<XrpcResponse, HttpTransportError>> {
        Box::pin(HttpTransport::send(self, request))
    }
}

/// Sends a request body one chunk at a time, waiting for the node's ack of the previous chunk
/// before sending the next.
async fn upload_request_body(
    id: u64,
    body: XrpcBody,
    commands: &mpsc::UnboundedSender<Command>,
    acks_rx: &mut mpsc::UnboundedReceiver<()>,
) -> Result<(), HttpTransportError> {
    let fail = |message: String| HttpTransportError { message };
    let closed = || fail("the message channel closed".to_owned());
    let mut pieces: futures::stream::BoxStream<'static, io::Result<Bytes>> = match body {
        XrpcBody::Json(body) => futures::stream::once(async move { Ok(Bytes::from(body)) }).boxed(),
        XrpcBody::Bytes(body) => body.boxed(),
    };
    let mut unacked = false;
    while let Some(piece) = pieces.next().await {
        let data = piece.map_err(|error| fail(format!("the request body failed: {error}")))?;
        // The node acks a chunk when the handler takes it, and takes no empty one: an
        // empty piece (the body of a query) would wait for an ack that never comes while
        // the handler waits for the end of the body.
        if data.is_empty() {
            continue;
        }
        if unacked {
            acks_rx.next().await.ok_or_else(closed)?;
        }
        commands
            .unbounded_send(Command::Send(Up::Chunk {
                id,
                data,
                end: false,
            }))
            .map_err(|_| closed())?;
        unacked = true;
    }
    if unacked {
        acks_rx.next().await.ok_or_else(closed)?;
    }
    commands
        .unbounded_send(Command::Send(Up::Chunk {
            id,
            data: Bytes::new(),
            end: true,
        }))
        .map_err(|_| closed())?;
    Ok(())
}

impl HttpTransport for MessagePortTransport {
    async fn send(&self, request: XrpcRequest) -> Result<XrpcResponse, HttpTransportError> {
        let fail = |message: String| HttpTransportError { message };
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (head, head_rx) = oneshot::channel();
        let (chunks, mut chunks_rx) = mpsc::unbounded();
        let (acks, mut acks_rx) = mpsc::unbounded();
        let mut guard = CancelOnDrop {
            id,
            commands: self.commands.clone(),
            ended: false,
        };
        let closed = || fail("the message channel closed".to_owned());
        self.commands
            .unbounded_send(Command::Open {
                id,
                up: Up::Request {
                    id,
                    method: request.method.as_str().to_owned(),
                    path: request.path,
                    headers: fields_of(&request.headers),
                },
                head,
                answer: Answer { chunks, acks },
            })
            .map_err(|_| closed())?;

        // The body goes up one chunk at a time, each waiting for the node's ack of the last. A
        // node that answers before it read the whole body ends the upload.
        let upload = upload_request_body(id, request.body, &self.commands, &mut acks_rx);
        let mut head_rx = head_rx;
        let head = {
            let upload = std::pin::pin!(upload);
            match futures::future::select(upload, &mut head_rx).await {
                futures::future::Either::Left((uploaded, head)) => {
                    uploaded?;
                    head.await
                }
                futures::future::Either::Right((head, _)) => {
                    // Ends the request body where it stands, so the handler does not wait for
                    // the rest. Answering before reading is half-duplex: a body still going up
                    // is cut off.
                    drop(self.commands.unbounded_send(Command::Send(Up::Chunk {
                        id,
                        data: Bytes::new(),
                        end: true,
                    })));
                    head
                }
            }
        };
        let (status, headers) = head.map_err(|_| closed())?.map_err(fail)?;
        let headers = headers_of(&headers).map_err(fail)?;
        let status = StatusCode::from_u16(status).map_err(|error| fail(error.to_string()))?;
        let is_json = headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(method_core::is_json_content_type);
        let commands = self.commands.clone();
        let ack = move || drop(commands.unbounded_send(Command::Send(Up::Ack { id })));
        if is_json {
            let mut body = Vec::new();
            loop {
                let (data, end) = chunks_rx.next().await.ok_or_else(closed)?.map_err(fail)?;
                body.extend_from_slice(&data);
                if end {
                    guard.ended = true;
                    break;
                }
                ack();
            }
            return Ok(XrpcResponse {
                status,
                headers,
                body: XrpcBody::Json(body),
            });
        }
        let mime = headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let length = headers
            .get(http::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok());
        // The body is the rest of the exchange: the guard moves into it, so dropping it
        // unread cancels the call, and each chunk the consumer takes is acked.
        let stream = futures::stream::unfold(
            (chunks_rx, guard, ack, false),
            |(mut chunks, mut guard, ack, finished)| async move {
                if finished {
                    return None;
                }
                match chunks.next().await {
                    None => Some((
                        Err(io::Error::other("the message channel closed")),
                        (chunks, guard, ack, true),
                    )),
                    Some(Err(message)) => {
                        Some((Err(io::Error::other(message)), (chunks, guard, ack, true)))
                    }
                    Some(Ok((data, end))) => {
                        if end {
                            guard.ended = true;
                        } else {
                            ack();
                        }
                        Some((Ok(data), (chunks, guard, ack, end)))
                    }
                }
            },
        )
        .filter(|chunk| futures::future::ready(!matches!(chunk, Ok(data) if data.is_empty())));
        let mut body = ByteBody::new(stream);
        if let Some(mime) = mime {
            body = body.with_mime(mime);
        }
        if let Some(length) = length {
            body = body.with_length(length);
        }
        Ok(XrpcResponse {
            status,
            headers,
            body: XrpcBody::Bytes(body),
        })
    }
}
