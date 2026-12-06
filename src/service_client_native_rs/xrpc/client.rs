use super::ws::WsIo;
use super::ws::WsMessage;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use method_core::ByteBody;
use method_core::MethodKind;
use method_core::XrpcMethod;
use reqwest::Url;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use service_client_core_rs::transport::RemoteXrpc;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcClientError;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
use service_client_core_rs::xrpc::decode_response;
use service_client_core_rs::xrpc::encode_request;
use service_core_rs::HttpMetadata;
use service_core_rs::RequestContext;
use service_core_rs::ResponseEnvelope;
use service_core_rs::xrpc::AUTHORIZATION_HEADER;
use service_core_rs::xrpc::REQUEST_ID_HEADER;

#[derive(Clone, Debug)]
pub struct XrpcClient {
    client: reqwest::Client,
    base_url: Url,
    max_response_bytes: usize,
    /// Set when every connection, the subscription handshake's included, goes to this Unix
    /// socket instead of the host in `base_url`.
    #[cfg(unix)]
    unix_socket: Option<std::path::PathBuf>,
}

/// A byte stream a subscription handshake runs over: TCP or a Unix socket.
trait HandshakeIo: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> HandshakeIo for T {}

impl XrpcClient {
    pub fn http_client(&self) -> &reqwest::Client {
        &self.client
    }
    pub fn base_url(&self) -> &Url {
        &self.base_url
    }

    /// A client for the node listening on the Unix socket at `path`. Requests are HTTP/1 over the
    /// socket; the URL only supplies the `Host` header and path prefix, so it is fixed.
    #[cfg(unix)]
    pub fn unix(
        path: impl Into<std::path::PathBuf>,
        max_response_bytes: usize,
    ) -> Result<Self, XrpcClientError<Value>> {
        let path = path.into();
        let client = reqwest::Client::builder()
            .unix_socket(path.as_path())
            .build()
            .map_err(|error| XrpcClientError::Transport {
                message: error.to_string(),
                outcome_unknown: false,
            })?;
        let mut this = Self::with_client(
            client,
            Url::parse("http://localhost/").expect("a constant URL parses"),
            max_response_bytes,
        )?;
        this.unix_socket = Some(path);
        Ok(this)
    }

    pub fn new(base_url: Url, max_response_bytes: usize) -> Result<Self, XrpcClientError<Value>> {
        if max_response_bytes == 0 {
            return Err(XrpcClientError::Encode(
                "response body limit must be positive".to_owned(),
            ));
        }
        let client =
            reqwest::Client::builder()
                .build()
                .map_err(|error| XrpcClientError::Transport {
                    message: error.to_string(),
                    outcome_unknown: false,
                })?;
        Self::with_client(client, base_url, max_response_bytes)
    }

    pub fn with_client(
        client: reqwest::Client,
        base_url: Url,
        max_response_bytes: usize,
    ) -> Result<Self, XrpcClientError<Value>> {
        if max_response_bytes == 0 {
            return Err(XrpcClientError::Encode(
                "response body limit must be positive".to_owned(),
            ));
        }
        Ok(Self {
            client,
            base_url,
            max_response_bytes,
            #[cfg(unix)]
            unix_socket: None,
        })
    }

    pub async fn execute<P, O, E>(
        &self,
        operation: XrpcMethod,
        context: RequestContext,
        metadata: &HttpMetadata,
        params: &P,
    ) -> Result<O, XrpcClientError<E>>
    where
        P: Serialize,
        O: DeserializeOwned,
        E: DeserializeOwned,
    {
        self.execute_with_metadata(operation, context, metadata, params)
            .await
            .map(|response| response.output)
    }

    pub async fn execute_with_metadata<P, O, E>(
        &self,
        operation: XrpcMethod,
        context: RequestContext,
        metadata: &HttpMetadata,
        params: &P,
    ) -> Result<ResponseEnvelope<O>, XrpcClientError<E>>
    where
        P: Serialize,
        O: DeserializeOwned,
        E: DeserializeOwned,
    {
        if operation.kind == MethodKind::Subscription {
            return Err(XrpcClientError::Protocol {
                message: "the unary HTTP adapter does not support subscriptions".to_owned(),
                outcome_unknown: false,
            });
        }
        let encoded = encode_request(operation, &context, metadata, params)
            .map_err(XrpcClientError::Encode)?;
        let outcome_unknown = operation.kind == MethodKind::Procedure;
        let response = self.exchange(encoded).await.map_err(|error| match error {
            ExchangeError::Transport(message) => XrpcClientError::Transport {
                message,
                outcome_unknown,
            },
            ExchangeError::Protocol(message) => XrpcClientError::Protocol {
                message,
                outcome_unknown,
            },
        })?;
        decode_response(
            operation,
            context.request_id,
            response.status,
            &response.headers,
            &response.body,
        )
    }

    /// One HTTP exchange: the request goes out and the response is read, a JSON body whole up to
    /// `max_response_bytes` and any other body as a stream.
    async fn exchange(&self, encoded: XrpcRequest) -> Result<XrpcResponse, ExchangeError> {
        let url = self
            .base_url
            .join(&encoded.path)
            .map_err(|error| ExchangeError::Transport(error.to_string()))?;
        // No reqwest timeout: `Transport` owns the deadline, so a spent budget surfaces as
        // `ContextError::DeadlineExceeded` and not as a racing transport error.
        let response = self
            .client
            .request(encoded.method, url)
            .headers(encoded.headers)
            .body(match encoded.body {
                XrpcBody::Json(body) => reqwest::Body::from(body),
                XrpcBody::Bytes(body) => reqwest::Body::wrap_stream(body),
            })
            .send()
            .await
            .map_err(|error| ExchangeError::Transport(error.to_string()))?;
        let status = response.status();
        let headers = response.headers().clone();
        let body = read_response_body(response, self.max_response_bytes).await?;
        Ok(XrpcResponse {
            status,
            headers,
            body,
        })
    }

    /// Opens the websocket of a subscription `request` (an `encode_subscription` request) and
    /// returns the text frames the server sends. The stream ends when the server closes the
    /// socket or the connection breaks.
    async fn open_subscription(
        &self,
        request: XrpcRequest,
    ) -> Result<BoxStream<'static, String>, HttpTransportError> {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;
        let url = self
            .base_url
            .join(&request.path)
            .map_err(|error| refused(error.to_string()))?;
        let host = url
            .host_str()
            .ok_or_else(|| refused("subscription URL has no host"))?
            .to_owned();
        let port = url
            .port_or_known_default()
            .ok_or_else(|| refused("subscription URL has no port"))?;
        if url.scheme() != "http" {
            return Err(refused(
                "websocket subscriptions require an http base URL (wss is not supported)",
            ));
        }
        let connect_failed = |error: std::io::Error| refused(error.to_string());
        #[cfg(unix)]
        let unix_socket = self.unix_socket.as_deref();
        #[cfg(not(unix))]
        let unix_socket: Option<&std::path::Path> = None;
        let mut stream: Box<dyn HandshakeIo> = match unix_socket {
            #[cfg(unix)]
            Some(path) => Box::new(
                tokio::net::UnixStream::connect(path)
                    .await
                    .map_err(connect_failed)?,
            ),
            #[cfg(not(unix))]
            Some(_) => unreachable!("a Unix socket client exists only on Unix"),
            None => Box::new(
                tokio::net::TcpStream::connect((host.as_str(), port))
                    .await
                    .map_err(connect_failed)?,
            ),
        };
        let key = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            // RFC 6455 §4.1: a random 16-byte nonce.
            rand::random::<[u8; 16]>(),
        );
        let path = match url.query() {
            Some(query) => format!("{}?{}", url.path(), query),
            None => url.path().to_owned(),
        };
        let mut handshake = format!(
            "GET {path} HTTP/1.1\r\nhost: {host}:{port}\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-key: {key}\r\nsec-websocket-version: 13\r\n",
        );
        for name in [REQUEST_ID_HEADER, AUTHORIZATION_HEADER] {
            if let Some(value) = request
                .headers
                .get(name)
                .and_then(|value| value.to_str().ok())
            {
                handshake.push_str(&format!("{name}: {value}\r\n"));
            }
        }
        handshake.push_str("\r\n");
        stream
            .write_all(handshake.as_bytes())
            .await
            .map_err(connect_failed)?;
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            if stream.read_exact(&mut byte).await.is_err() || head.len() > 16 * 1024 {
                return Err(refused("websocket handshake failed"));
            }
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head).into_owned();
        if !head.starts_with("HTTP/1.1 101") {
            return Err(refused(format!(
                "websocket handshake refused: {}",
                head.lines().next().unwrap_or_default()
            )));
        }
        Ok(
            futures::stream::unfold(Some(WsIo::new(stream, true)), |socket| async move {
                let mut socket = socket?;
                match socket.read_message().await {
                    Ok(Some(WsMessage::Text(text))) => Some((text, Some(socket))),
                    Ok(Some(WsMessage::Close)) | Ok(None) | Err(_) => None,
                }
            })
            .boxed(),
        )
    }
}

fn refused(message: impl Into<String>) -> HttpTransportError {
    HttpTransportError {
        message: message.into(),
    }
}

impl RemoteXrpc for XrpcClient {
    fn send(
        &self,
        request: XrpcRequest,
    ) -> BoxFuture<'_, Result<XrpcResponse, HttpTransportError>> {
        let this = self.clone();
        Box::pin(async move {
            this.exchange(request)
                .await
                .map_err(|error| HttpTransportError {
                    message: match error {
                        ExchangeError::Transport(message) | ExchangeError::Protocol(message) => {
                            message
                        }
                    },
                })
        })
    }

    fn subscribe(
        &self,
        request: XrpcRequest,
    ) -> BoxFuture<'_, Result<BoxStream<'static, String>, HttpTransportError>> {
        let this = self.clone();
        Box::pin(async move { this.open_subscription(request).await })
    }
}

enum ExchangeError {
    Transport(String),
    Protocol(String),
}

async fn read_response_body(
    response: reqwest::Response,
    max_bytes: usize,
) -> Result<XrpcBody, ExchangeError> {
    let mime = response
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let length = response.content_length();
    if mime
        .as_deref()
        .is_none_or(method_core::is_json_content_type)
    {
        if length.is_some_and(|length| length > max_bytes as u64) {
            return Err(ExchangeError::Protocol(
                "XRPC response body exceeds configured limit".to_owned(),
            ));
        }
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| ExchangeError::Transport(error.to_string()))?;
            if body.len().saturating_add(chunk.len()) > max_bytes {
                return Err(ExchangeError::Protocol(
                    "XRPC response body exceeds configured limit".to_owned(),
                ));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(XrpcBody::Json(body))
    } else {
        let stream = response
            .bytes_stream()
            .map(|chunk| chunk.map_err(std::io::Error::other));
        let mut body = ByteBody::new(stream);
        if let Some(mime) = mime {
            body = body.with_mime(mime);
        }
        if let Some(length) = length {
            body = body.with_length(length);
        }
        Ok(XrpcBody::Bytes(body))
    }
}
