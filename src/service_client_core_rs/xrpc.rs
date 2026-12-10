//! The XRPC envelope: how a method and its request context become an HTTP request, and how
//! an HTTP response becomes the method's output or error. A transport implementing
//! [`HttpTransport`] only moves the bytes; everything about the wire format lives here, in the
//! same shape as the host's XRPC router.

use crate::client::UnaryTransport;
use futures::StreamExt;
use futures::stream::BoxStream;
use http::HeaderMap;
use http::HeaderValue;
use http::Method;
use http::StatusCode;
use http::header;
use method_core::ByteBody;
use method_core::Encoding;
use method_core::HttpInput;
use method_core::HttpMethod;
use method_core::MethodKind;
use method_core::Subscription;
use method_core::Unary;
use method_core::XrpcMethod;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use service_core_rs::Body;
use service_core_rs::ClientError;
use service_core_rs::Envelope;
use service_core_rs::EventFrame;
use service_core_rs::HttpMetadata;
use service_core_rs::RequestContext;
use service_core_rs::ResponseEnvelope;
use service_core_rs::ResponseMetadata;
use service_core_rs::xrpc::AUTHORIZATION_HEADER;
use service_core_rs::xrpc::DOMAIN_ERROR_FIELD;
use service_core_rs::xrpc::IDEMPOTENCY_KEY_HEADER;
use service_core_rs::xrpc::REQUEST_ID_HEADER;
use service_core_rs::xrpc::TIMEOUT_HEADER;
use service_core_rs::xrpc::TRACEPARENT_HEADER;
use service_core_rs::xrpc::XrpcErrorEnvelope;
use std::future::Future;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum XrpcClientError<E> {
    #[error("failed to encode XRPC request: {0}")]
    Encode(String),
    #[error("XRPC transport failed: {message}")]
    Transport {
        message: String,
        outcome_unknown: bool,
    },
    #[error("XRPC protocol response failed: {message}")]
    Protocol {
        message: String,
        outcome_unknown: bool,
    },
    #[error("XRPC domain error ({status}): {error:?}")]
    Domain {
        status: StatusCode,
        error: E,
        outcome_unknown: bool,
    },
    #[error("XRPC HTTP error ({status}): {body}")]
    Http {
        status: StatusCode,
        body: Value,
        outcome_unknown: bool,
    },
}

impl<E> From<XrpcClientError<E>> for ClientError<E> {
    fn from(error: XrpcClientError<E>) -> Self {
        match error {
            XrpcClientError::Domain { error, .. } => Self::Method(error),
            XrpcClientError::Encode(message) => Self::Transport {
                message,
                outcome_unknown: false,
            },
            XrpcClientError::Transport {
                message,
                outcome_unknown,
            }
            | XrpcClientError::Protocol {
                message,
                outcome_unknown,
            } => Self::Transport {
                message,
                outcome_unknown,
            },
            XrpcClientError::Http {
                status,
                body,
                outcome_unknown,
            } => Self::Transport {
                message: format!("HTTP {status}: {body}"),
                outcome_unknown,
            },
        }
    }
}

/// An encoded XRPC body. JSON messages are bounded bytes; byte messages remain a
/// pull-based stream and are never collected by the transport.
#[derive(Debug)]
pub enum XrpcBody {
    Json(Vec<u8>),
    Bytes(ByteBody),
}

impl XrpcBody {
    pub fn json(bytes: impl Into<Vec<u8>>) -> Self {
        Self::Json(bytes.into())
    }
}

/// An encoded unary request. `path` is relative to the server's base URL and carries the query
/// string of a query method; the deadline travels in a header.
#[derive(Debug)]
pub struct XrpcRequest {
    pub method: Method,
    /// Relative to the dispatch the transport is bound to (`xrpc/<nsid>?<query>`), or an absolute
    /// `http(s)` URL (HTTP's absolute-form) for a request to anywhere else. The host refuses the
    /// latter unless the routine's `#net` permbind and the cartridge's grant allow it.
    pub path: String,
    pub headers: HeaderMap,
    pub body: XrpcBody,
}

#[derive(Debug)]
pub struct XrpcResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: XrpcBody,
}
/// The HTTP exchange failed before a response was read, or while reading it.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{message}")]
pub struct HttpTransportError {
    pub message: String,
}

/// Moves one [`XrpcRequest`] to the server and returns its [`XrpcResponse`]. A guest implements
/// this over its HTTP import, a host over its HTTP client; [`Xrpc`] turns it into a
/// [`UnaryTransport`] for every unary method. The future carries no `Send` bound for the
/// same reason [`UnaryTransport`]'s does. The request's `x-timeout-ms` header is the budget the
/// call has left; the implementation, or the server it talks to, enforces it.
pub trait HttpTransport {
    fn send(
        &self,
        request: XrpcRequest,
    ) -> impl Future<Output = Result<XrpcResponse, HttpTransportError>>;
}

/// A [`UnaryTransport`] speaking the XRPC envelope over an [`HttpTransport`].
#[derive(Debug, Clone)]
pub struct Xrpc<H>(pub H);

impl<H: HttpTransport, P: Unary> UnaryTransport<P> for Xrpc<H> {
    async fn call(
        &self,
        request: Envelope<P>,
    ) -> Result<ResponseEnvelope<P::Output>, ClientError<P::Error>> {
        exchange(request, |encoded| self.0.send(encoded)).await
    }
}

/// One unary call: encodes `request`, has `send` move it, and decodes the response. [`Xrpc`]
/// runs it over an [`HttpTransport`]; the client's `Transport` runs it over its
/// [`crate::transport::RemoteXrpc`] directly, because a call through the generic [`Xrpc`] hides
/// the future's `Send` from the compiler there.
pub(crate) async fn exchange<P: Unary, F>(
    mut request: Envelope<P>,
    send: impl FnOnce(XrpcRequest) -> F,
) -> Result<ResponseEnvelope<P::Output>, ClientError<P::Error>>
where
    F: Future<Output = Result<XrpcResponse, HttpTransportError>>,
{
    let body = request.take_body();
    let Envelope {
        context,
        metadata,
        params,
        ..
    } = request;
    let encoded = encode_request_with_body(P::XRPC, &context, &metadata, &params, body)
        .map_err(XrpcClientError::<P::Error>::Encode)?;
    let outcome_unknown = P::XRPC.kind == MethodKind::Procedure;
    let response = send(encoded)
        .await
        .map_err(|error| XrpcClientError::<P::Error>::Transport {
            message: error.message,
            outcome_unknown,
        })?;
    Ok(decode_response(
        P::XRPC,
        context.request_id,
        response.status,
        &response.headers,
        &response.body,
    )?)
}

/// Writes the headers every XRPC hop carries from a call's context: `x-request-id`,
/// `traceparent`/`tracestate`, `authorization`, `idempotency-key` and the remaining budget as a
/// relative `x-timeout-ms` (like gRPC's `grpc-timeout`, so a hop re-derives it from its own
/// clock). The server side parses the same set in `service_utils_rs`'s `request_context`.
pub fn write_context_headers(
    headers: &mut HeaderMap,
    context: &RequestContext,
    metadata: &HttpMetadata,
) -> Result<(), String> {
    headers.insert(
        REQUEST_ID_HEADER,
        HeaderValue::from_str(&context.request_id.to_string())
            .map_err(|error| error.to_string())?,
    );
    for (name, value) in [
        (TRACEPARENT_HEADER, context.trace.traceparent()),
        ("tracestate", context.trace.tracestate()),
    ] {
        if let Some(value) = value {
            headers.insert(
                name,
                HeaderValue::from_str(value).map_err(|error| error.to_string())?,
            );
        }
    }
    if let Some(value) = &metadata.authorization {
        headers.insert(
            AUTHORIZATION_HEADER,
            HeaderValue::from_str(value).map_err(|error| error.to_string())?,
        );
    }
    if let Some(value) = &metadata.idempotency_key {
        headers.insert(
            IDEMPOTENCY_KEY_HEADER,
            HeaderValue::from_str(value).map_err(|error| error.to_string())?,
        );
    }
    if let Some(range) = &metadata.range {
        headers.insert(
            "range",
            HeaderValue::from_str(&range.to_string()).map_err(|error| error.to_string())?,
        );
    }
    if let Some(remaining) = context.remaining_budget() {
        headers.insert(
            TIMEOUT_HEADER,
            HeaderValue::from_str(&remaining.as_millis().to_string())
                .map_err(|error| error.to_string())?,
        );
    }
    Ok(())
}

/// Encodes a call with only typed parameters. A byte-input call also needs the stream
/// attached to its [`Envelope`]; use [`Xrpc`] to send that envelope over HTTP.
pub fn encode_request<P: Serialize>(
    operation: XrpcMethod,
    context: &RequestContext,
    metadata: &HttpMetadata,
    params: &P,
) -> Result<XrpcRequest, String> {
    encode_request_with_body(operation, context, metadata, params, None)
}

fn encode_request_with_body<P: Serialize>(
    operation: XrpcMethod,
    context: &RequestContext,
    metadata: &HttpMetadata,
    params: &P,
    attachment: Option<Body>,
) -> Result<XrpcRequest, String> {
    if operation.kind == MethodKind::Subscription {
        return Err("the unary HTTP adapter does not support subscriptions".to_owned());
    }
    let mut path = format!("xrpc/{}", operation.nsid);
    if operation.input == HttpInput::Query {
        let query = serde_urlencoded::to_string(params).map_err(|error| error.to_string())?;
        if !query.is_empty() {
            path.push('?');
            path.push_str(&query);
        }
    }
    let mut headers = HeaderMap::new();
    write_context_headers(&mut headers, context, metadata)?;
    let body = match (operation.input_encoding, attachment) {
        (Encoding::Json, None) => match operation.input {
            HttpInput::Query => XrpcBody::json(Vec::new()),
            HttpInput::JsonBody => {
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
                XrpcBody::json(serde_json::to_vec(params).map_err(|error| error.to_string())?)
            }
        },
        (Encoding::Bytes { mime }, Some(Body::Bytes(stream))) => {
            // Keep the sender's media type (including parameters) on the wire; dispatch
            // compares its essence with the declared type. The transport pulls the stream.
            let sent = stream.mime.as_deref();
            if let (Some(declared), Some(sent)) = (mime, sent)
                && !method_core::content_type_essence(sent).eq_ignore_ascii_case(declared)
            {
                return Err(format!(
                    "{} expects {declared}, received {sent}",
                    operation.nsid
                ));
            }
            let content_type = sent.or(mime).unwrap_or("application/octet-stream");
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_str(content_type).map_err(|error| error.to_string())?,
            );
            if let Some(length) = stream.length {
                headers.insert(header::CONTENT_LENGTH, length.into());
            }
            XrpcBody::Bytes(stream)
        }
        (Encoding::Bytes { .. }, None) => {
            return Err(format!("{} requires a byte body", operation.nsid));
        }
        (Encoding::Descriptors, _) => {
            return Err(format!(
                "{} requires file descriptors, which HTTP cannot carry",
                operation.nsid
            ));
        }
        (_, Some(body)) => {
            return Err(format!(
                "{} does not accept an attached {} body",
                operation.nsid,
                body.case()
            ));
        }
    };
    Ok(XrpcRequest {
        method: match operation.method {
            HttpMethod::Get => Method::GET,
            HttpMethod::Post => Method::POST,
        },
        path,
        headers,
        body,
    })
}

pub fn decode_response<O, E>(
    operation: XrpcMethod,
    request_id: uuid::Uuid,
    status: StatusCode,
    headers: &HeaderMap,
    body: &XrpcBody,
) -> Result<ResponseEnvelope<O>, XrpcClientError<E>>
where
    O: DeserializeOwned,
    E: DeserializeOwned,
{
    let body = match body {
        XrpcBody::Json(body) => body,
        XrpcBody::Bytes(_) => {
            return Err(XrpcClientError::Protocol {
                message: "expected a JSON XRPC response, received a byte stream".to_owned(),
                outcome_unknown: operation.kind == MethodKind::Procedure,
            });
        }
    };
    if let Err(message) = response_request_id(headers, request_id) {
        return Err(XrpcClientError::Protocol {
            message,
            outcome_unknown: operation.kind == MethodKind::Procedure,
        });
    }
    let invalid_json = |error: serde_json::Error| XrpcClientError::Protocol {
        message: format!("invalid JSON XRPC response: {error}"),
        outcome_unknown: operation.kind == MethodKind::Procedure,
    };
    if status.is_success() {
        // The output decodes straight from the body. Only an error response goes through a
        // `Value`, which it needs to find the typed error inside the envelope and to keep an
        // untyped body.
        let output = serde_json::from_slice::<O>(body).map_err(|error| {
            if error.is_data() {
                XrpcClientError::Protocol {
                    message: format!("invalid XRPC success payload: {error}"),
                    outcome_unknown: operation.kind == MethodKind::Procedure,
                }
            } else {
                invalid_json(error)
            }
        })?;
        let metadata = ResponseMetadata::read_headers(headers).map_err(|message| {
            XrpcClientError::Protocol {
                message,
                outcome_unknown: operation.kind == MethodKind::Procedure,
            }
        })?;
        return Ok(ResponseEnvelope { output, metadata });
    }
    let value = serde_json::from_slice::<Value>(body).map_err(invalid_json)?;
    let envelope = match serde_json::from_value::<XrpcErrorEnvelope>(value.clone()) {
        Ok(envelope) => envelope,
        Err(error) => {
            return Err(XrpcClientError::Protocol {
                message: format!("invalid XRPC error envelope: {error}"),
                outcome_unknown: operation.kind == MethodKind::Procedure,
            });
        }
    };
    let typed = envelope
        .details()
        .get(DOMAIN_ERROR_FIELD)
        .cloned()
        .unwrap_or_else(|| value.clone());
    match serde_json::from_value::<E>(typed) {
        Ok(error) => Err(XrpcClientError::Domain {
            status,
            error,
            outcome_unknown: operation.kind == MethodKind::Procedure && status.is_server_error(),
        }),
        Err(_) => Err(XrpcClientError::Http {
            status,
            body: value,
            outcome_unknown: operation.kind == MethodKind::Procedure,
        }),
    }
}

fn response_request_id(headers: &HeaderMap, expected: uuid::Uuid) -> Result<(), String> {
    let Some(value) = headers.get(REQUEST_ID_HEADER) else {
        return Ok(());
    };
    let value = value
        .to_str()
        .map_err(|_| "XRPC response x-request-id was not valid ASCII".to_owned())?;
    let actual = value
        .parse::<uuid::Uuid>()
        .map_err(|_| "XRPC response x-request-id was not a UUID".to_owned())?;
    if actual != expected {
        return Err("XRPC response x-request-id did not match the request".to_owned());
    }
    Ok(())
}

/// The request that opens a subscription: a GET of `xrpc/<nsid>?<params>` carrying the call's
/// request id and authorization. A [`crate::transport::RemoteXrpc`] opens the event stream with
/// it. The remaining context headers are left out: the server's budget for a unary call would
/// end a stream that is meant to live on, and the client enforces the deadline between frames.
pub fn encode_subscription<P: Serialize>(
    operation: XrpcMethod,
    context: &RequestContext,
    metadata: &HttpMetadata,
    params: &P,
) -> Result<XrpcRequest, String> {
    let query = serde_urlencoded::to_string(params).map_err(|error| error.to_string())?;
    let mut path = format!("xrpc/{}", operation.nsid);
    if !query.is_empty() {
        path.push('?');
        path.push_str(&query);
    }
    let mut headers = HeaderMap::new();
    headers.insert(
        REQUEST_ID_HEADER,
        HeaderValue::from_str(&context.request_id.to_string())
            .map_err(|error| error.to_string())?,
    );
    if let Some(value) = &metadata.authorization {
        headers.insert(
            AUTHORIZATION_HEADER,
            HeaderValue::from_str(value).map_err(|error| error.to_string())?,
        );
    }
    Ok(XrpcRequest {
        method: Method::GET,
        path,
        headers,
        body: XrpcBody::json(Vec::new()),
    })
}

/// What [`decode_event_frames`] yields: a subscription's typed frames, or the error that ended it.
pub type EventFrames<P> = BoxStream<
    'static,
    Result<EventFrame<<P as Subscription>::Event>, ClientError<<P as method_core::Method>::Error>>,
>;

/// Decodes the text frames a subscription's server sends (`{"open":..}`, `{"event":..}`,
/// `{"error":..}`) into the typed event frames. The server closing the stream ends it with
/// [`EventFrame::End`]; a frame that does not decode, or an error frame, ends it without one so
/// the client reports a truncated subscription.
pub fn decode_event_frames<P: Subscription>(texts: BoxStream<'static, String>) -> EventFrames<P> {
    futures::stream::unfold(Some(texts), |texts| async move {
        let mut texts = texts?;
        loop {
            let Some(text) = texts.next().await else {
                return Some((Ok(EventFrame::End), None));
            };
            let Ok(value) = serde_json::from_str::<Value>(&text) else {
                return None;
            };
            if let Some(open) = value.get("open") {
                let metadata: ResponseMetadata = open
                    .get("metadata")
                    .cloned()
                    .and_then(|metadata| serde_json::from_value(metadata).ok())
                    .unwrap_or_default();
                return Some((Ok(EventFrame::Open(metadata)), Some(texts)));
            } else if let Some(event) = value.get("event") {
                return match serde_json::from_value::<P::Event>(event.clone()) {
                    Ok(event) => Some((Ok(EventFrame::Event(event)), Some(texts))),
                    Err(_) => None,
                };
            } else if let Some(error) = value.get("error") {
                return serde_json::from_value::<P::Error>(error.clone())
                    .ok()
                    .map(|error| (Err(ClientError::Method(error)), None));
            }
        }
    })
    .boxed()
}
