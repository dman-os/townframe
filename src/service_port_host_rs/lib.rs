//! The node's listener for the message-port transport: [`serve_port`] reads page requests off a
//! channel and feeds them to an axum router, the one the XRPC listeners serve, so a service
//! does not know which transport a call came from. Build the router with the page edge (what
//! stamps `Origin::Page` on its calls); this crate only moves messages.
//!
//! The whole exchange is one future, with no spawned tasks, so the embedder decides where it
//! runs (a browser worker polls it with `spawn_local`).

use std::collections::HashMap;
use std::io;

use axum::body::Body;
use bytes::Bytes;
use futures::FutureExt;
use futures::Sink;
use futures::SinkExt;
use futures::Stream;
use futures::StreamExt;
use futures::channel::mpsc;
use futures::future::AbortHandle;
use futures::future::Abortable;
use futures::future::Aborted;
use futures::stream::FuturesUnordered;
use http::Request;
use service_port_rs::Down;
use service_port_rs::Up;
use service_port_rs::headers_of;
use tower::ServiceExt;

/// What the loop keeps of one request in flight.
struct Flight {
    /// The request body's chunks, as the handler reads them.
    body: mpsc::UnboundedSender<io::Result<Bytes>>,
    /// The page's acks of the response chunks.
    acks: mpsc::UnboundedSender<()>,
    abort: AbortHandle,
}

/// Serves the channel `(sink, stream)` with `router` until the page's end closes.
pub async fn serve_port<S, R>(mut sink: S, mut stream: R, router: axum::Router)
where
    S: Sink<Down> + Unpin,
    R: Stream<Item = Up> + Unpin,
{
    let (outbox, mut outgoing) = mpsc::unbounded::<Down>();
    let mut flights: HashMap<u64, Flight> = HashMap::new();
    let mut running = FuturesUnordered::new();
    loop {
        futures::select! {
            up = stream.next().fuse() => {
                let Some(up) = up else { break };
                match up {
                    Up::Request { id, method, path, headers } => {
                        let (body, body_rx) = mpsc::unbounded();
                        let (acks, acks_rx) = mpsc::unbounded();
                        let (abort, registration) = AbortHandle::new_pair();
                        flights.insert(id, Flight { body, acks, abort });
                        let router = router.clone();
                        let outbox = outbox.clone();
                        running.push(Abortable::new(
                            answer(id, method, path, headers, body_rx, acks_rx, router, outbox),
                            registration,
                        ));
                    }
                    Up::Chunk { id, data, end } => {
                        if let Some(flight) = flights.get(&id) {
                            if !data.is_empty() {
                                drop(flight.body.unbounded_send(Ok(data)));
                            }
                            if end {
                                flight.body.close_channel();
                            }
                        }
                    }
                    Up::Ack { id } => {
                        if let Some(flight) = flights.get(&id) {
                            drop(flight.acks.unbounded_send(()));
                        }
                    }
                    Up::Cancel { id } => {
                        if let Some(flight) = flights.remove(&id) {
                            flight.abort.abort();
                        }
                    }
                }
            }
            down = outgoing.next() => {
                if let Some(down) = down
                    && sink.send(down).await.is_err()
                {
                    break;
                }
            }
            finished = running.select_next_some() => {
                // A request ends by answering or by being aborted; either way it is done.
                match finished {
                    Ok(()) | Err(Aborted) => {}
                }
            }
        }
        flights.retain(|_, flight| !flight.abort.is_aborted());
    }
    for (_, flight) in flights {
        flight.abort.abort();
    }
}

/// Runs one request through the router and sends its response, chunk by acked chunk. A router
/// never fails (an error is a response), so only a malformed request is [`Down::Failed`].
#[expect(
    clippy::too_many_arguments,
    reason = "in-flight request fields and channel handles passed from the select loop into one per-request task"
)]
async fn answer(
    id: u64,
    method: String,
    path: String,
    headers: service_port_rs::Fields,
    body: mpsc::UnboundedReceiver<io::Result<Bytes>>,
    mut acks: mpsc::UnboundedReceiver<()>,
    router: axum::Router,
    outbox: mpsc::UnboundedSender<Down>,
) {
    // The outbox is only closed when the loop is gone.
    let send = |down: Down| drop(outbox.unbounded_send(down));
    let failed = |message: String| send(Down::Failed { id, message });
    let headers = match headers_of(&headers) {
        Ok(headers) => headers,
        Err(message) => return failed(message),
    };
    // A request's body chunk is acked when the router's handler takes it.
    let acking = outbox.clone();
    let body = if matches!(method.as_str(), "GET" | "HEAD") {
        // No body: the router refuses a query whose body is a stream, empty or not, so the empty
        // end chunk the page sends is acked here and never reaches it.
        drop(body);
        send(Down::Ack { id });
        Body::empty()
    } else {
        Body::from_stream(body.map(move |chunk| {
            drop(acking.unbounded_send(Down::Ack { id }));
            chunk
        }))
    };
    let mut request = match Request::builder()
        .method(method.as_str())
        .uri(format!("/{}", path.trim_start_matches('/')))
        .body(body)
    {
        Ok(request) => request,
        Err(error) => return failed(format!("a malformed request: {error}")),
    };
    *request.headers_mut() = headers;
    let response = match router.oneshot(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let (parts, body) = response.into_parts();
    send(Down::Response {
        id,
        status: parts.status.as_u16(),
        headers: service_port_rs::fields_of(&parts.headers),
    });
    let mut body = body.into_data_stream();
    while let Some(chunk) = body.next().await {
        match chunk {
            Ok(data) => {
                send(Down::Chunk {
                    id,
                    data,
                    end: false,
                });
                // The next chunk waits for the page to take this one.
                if acks.next().await.is_none() {
                    return;
                }
            }
            Err(error) => return failed(format!("the response body failed: {error}")),
        }
    }
    send(Down::Chunk {
        id,
        data: Bytes::new(),
        end: true,
    });
}

#[cfg(test)]
mod tests;
