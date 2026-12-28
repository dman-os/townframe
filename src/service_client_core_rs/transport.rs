use std::future::Future;
use std::sync::Arc;

use futures::StreamExt;
use futures::future::BoxFuture;
use irpc::Channels;
use irpc::Service;
use irpc::WithChannels;
use irpc::channel::mpsc;
use irpc::channel::none::NoReceiver;
use irpc::channel::oneshot;
use method_core::ContextError;
use method_core::Subscription;
use method_core::Unary;
use service_core_rs::CallOrigin;
use service_core_rs::ClientError;
use service_core_rs::Envelope;
use service_core_rs::EventFrame;
use service_core_rs::EventReply;
use service_core_rs::Reply;
use service_core_rs::RequestContext;
use service_core_rs::ResponseEnvelope;
use service_core_rs::TransportContext;

use crate::Subscribed;
use crate::SubscriptionTransport;
use crate::UnaryTransport;
use crate::xrpc::HttpTransportError;
use crate::xrpc::XrpcRequest;
use crate::xrpc::XrpcResponse;

/// The client service code stores: the core client over the [`Transport`] of `Proto`.
pub type Client<Proto> = crate::Client<Transport<Proto>>;

/// The XRPC client behind [`Transport::Remote`], object safe so that the transport enum names
/// no concrete HTTP stack: reqwest and sockets stay in `service_client_native_rs`, a browser
/// node plugs its MessagePort transport in. Everything is `Send`, as the rest of the dispatch
/// path is on every target (`Provider` is an `async_trait`); a transport over JS handles wraps
/// them for the one thread of a worker.
///
/// It only moves bytes: [`crate::xrpc`] owns the envelope encoding and decoding on both sides.
/// It carries unary calls only: nothing streams events over a wire, so [`Transport`] refuses to
/// subscribe over one.
pub trait RemoteXrpc: Send + Sync {
    /// One unary exchange, as [`HttpTransport::send`].
    fn send(&self, request: XrpcRequest)
    -> BoxFuture<'_, Result<XrpcResponse, HttpTransportError>>;
}

/// Routes one protocol message into a host in-process, without a wire.
pub trait InlineRoute<Proto: Service>: Send + Sync {
    fn route_inline(self: Arc<Self>, message: Proto::Message) -> BoxFuture<'static, ()>;
}

/// The in-process transports carry the [`CallOrigin`] their caller states, stamped on every
/// request as its [`TransportContext`]; the host trusts it because the message never left the
/// process. XRPC carries none: the server derives the transport context from the connection.
pub enum Transport<Proto: Service> {
    /// Messages are handed to a host in this process.
    Direct(Arc<dyn InlineRoute<Proto>>, CallOrigin),
    /// Messages go through a same-node IRPC queue.
    Irpc(irpc::Client<Proto>, CallOrigin),
    /// XRPC to a server somewhere else, over whatever carries it: reqwest or a Unix socket
    /// natively, iroh streams, a MessagePort in a browser. The seam is [`RemoteXrpc`], so this
    /// crate holds no HTTP client and builds for the browser.
    Remote(Arc<dyn RemoteXrpc>),
}

impl<Proto: Service> Transport<Proto> {
    pub fn direct<R: InlineRoute<Proto> + 'static>(host: Arc<R>, origin: CallOrigin) -> Self {
        Self::Direct(host, origin)
    }

    pub fn irpc(client: irpc::Client<Proto>, origin: CallOrigin) -> Self {
        Self::Irpc(client, origin)
    }

    pub fn remote(remote: impl RemoteXrpc + 'static) -> Self {
        Self::Remote(Arc::new(remote))
    }

    /// Establishes how `request` reaches the host, overwriting whatever the caller put there:
    /// only the transport says where a call comes from. XRPC sends no transport context at all.
    fn stamp<P>(&self, request: &mut Envelope<P>) {
        match self {
            Self::Direct(_, origin) => {
                request.set_transport(TransportContext::Direct { origin: *origin })
            }
            Self::Irpc(_, origin) => {
                request.set_transport(TransportContext::Irpc { origin: *origin })
            }
            Self::Remote(_) => {}
        }
    }
}

impl<Proto: Service> Clone for Transport<Proto> {
    fn clone(&self) -> Self {
        match self {
            Self::Direct(host, origin) => Self::Direct(Arc::clone(host), *origin),
            Self::Irpc(client, origin) => Self::Irpc(client.clone(), *origin),
            Self::Remote(remote) => Self::Remote(Arc::clone(remote)),
        }
    }
}

impl<Proto: Service> std::fmt::Debug for Transport<Proto> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Direct(..) => "direct",
            Self::Irpc(..) => "irpc",
            Self::Remote(_) => "remote",
        })
    }
}

impl<Proto, P> UnaryTransport<P> for Transport<Proto>
where
    Proto: Service + From<Envelope<P>>,
    P: Unary,
    Proto::Message: From<WithChannels<Envelope<P>, Proto>>,
    Envelope<P>: Channels<Proto, Tx = Reply<P>, Rx = NoReceiver>,
{
    async fn call(
        &self,
        mut request: Envelope<P>,
    ) -> Result<ResponseEnvelope<P::Output>, ClientError<P::Error>> {
        let context = request.context.clone();
        self.stamp(&mut request);
        // A byte body is a stream moved with the message (ADR 042 §2). Only a transport that
        // moves the message itself carries it: a wire would silently drop the request stream
        // (it is not serialized) and cannot return the response one, so it is refused here.
        if (P::XRPC.input_encoding.is_bytes()
            || matches!(P::XRPC.input_encoding, method_core::Encoding::Descriptors)
            || P::XRPC.output_encoding.is_bytes())
            && match self {
                Self::Direct(..) => false,
                Self::Irpc(client, _) => client.as_local().is_none(),
                Self::Remote(_) => true,
            }
        {
            return Err(ClientError::transport(
                format!(
                    "`{}` has a byte body, which only an in-process client carries; over HTTP it is the raw body of `/xrpc/{}` on the node's router",
                    P::XRPC.nsid,
                    P::XRPC.nsid
                ),
                false,
            ));
        }
        within_deadline(
            &context,
            Box::pin(async {
                match self {
                    Self::Direct(host, _) => {
                        let (tx, rx) = oneshot::channel();
                        let message = Proto::Message::from(WithChannels::from((request, tx)));
                        Arc::clone(host).route_inline(message).await;
                        rx.await
                            .map_err(|error| ClientError::transport(error, false))?
                            .map_err(ClientError::Method)
                    }
                    Self::Irpc(client, _) => {
                        let _scope = request.context.cancellation.begin_transport_request()?;
                        client
                            .rpc(request)
                            .await
                            .map_err(|error| {
                                ClientError::transport(
                                    error,
                                    P::XRPC.kind.transport_outcome_unknown(),
                                )
                            })?
                            .map_err(ClientError::Method)
                    }
                    Self::Remote(remote) => {
                        request.context.validate()?;
                        crate::xrpc::exchange(request, |encoded| remote.send(encoded)).await
                    }
                }
            }),
        )
        .await
    }
}

impl<Proto, P> SubscriptionTransport<P> for Transport<Proto>
where
    Proto: Service + From<Envelope<P>>,
    P: Subscription,
    Proto::Message: From<WithChannels<Envelope<P>, Proto>>,
    Envelope<P>: Channels<Proto, Tx = EventReply<P>, Rx = NoReceiver>,
{
    async fn subscribe(
        &self,
        mut request: Envelope<P>,
        buffer: usize,
    ) -> Result<Subscribed<P>, ClientError<P::Error>> {
        let context = request.context.clone();
        self.stamp(&mut request);
        let subscribed = within_deadline(
            &context,
            Box::pin(async {
                match self {
                    Self::Direct(host, _) => {
                        let (tx, rx) = mpsc::channel(buffer);
                        let message = Proto::Message::from(WithChannels::from((request, tx)));
                        Arc::clone(host).route_inline(message).await;
                        Ok(frames(rx, None))
                    }
                    Self::Irpc(client, _) => {
                        let scope = request.context.cancellation.begin_transport_request()?;
                        let receiver = client
                            .server_streaming(request, buffer)
                            .await
                            .map_err(|error| ClientError::transport(error, true))?;
                        Ok(frames(receiver, scope))
                    }
                    Self::Remote(_) => Err(ClientError::transport(
                        format!(
                            "`{}` streams events, which only an in-process client carries; XRPC serves unary methods only",
                            P::XRPC.nsid
                        ),
                        false,
                    )),
                }
            }),
        )
        .await?;
        Ok(bounded(subscribed, context))
    }
}

/// Fails with [`ContextError::DeadlineExceeded`] when `operation` outlives the context's
/// remaining budget. The transport enforces the deadline, as a gRPC channel does, so the core
/// client holds no timer and runs on a guest with no tokio runtime. Callers box `operation`: it
/// holds the whole request, and an unboxed copy per transport call stacks up through the nested
/// client calls of a node and overflows the stack of a debug build.
async fn within_deadline<T, E: From<ContextError>>(
    context: &RequestContext,
    operation: impl Future<Output = Result<T, ClientError<E>>>,
) -> Result<T, ClientError<E>> {
    match context.remaining_budget() {
        Some(budget) => n0_future::time::timeout(budget, operation)
            .await
            .unwrap_or_else(|_| Err(ContextError::DeadlineExceeded.into())),
        None => operation.await,
    }
}

/// Ends `subscribed` with [`ContextError::DeadlineExceeded`] when the budget runs out between
/// frames. A spent budget wins over a frame that is already buffered.
fn bounded<P: Subscription>(subscribed: Subscribed<P>, context: RequestContext) -> Subscribed<P> {
    let Subscribed { frames, scope } = subscribed;
    let frames = futures::stream::unfold((frames, context), |(mut frames, context)| async move {
        let frame = match context.remaining_budget() {
            Some(budget) if budget.is_zero() => Some(Err(ContextError::DeadlineExceeded.into())),
            Some(budget) => n0_future::time::timeout(budget, frames.next())
                .await
                .unwrap_or_else(|_| Some(Err(ContextError::DeadlineExceeded.into()))),
            None => frames.next().await,
        };
        frame.map(|frame| (frame, (frames, context)))
    });
    Subscribed {
        frames: frames.boxed(),
        scope,
    }
}

/// The frames of an irpc receiver as a [`Subscribed`]. The receiver closing ends the stream.
fn frames<P: Subscription>(
    receiver: mpsc::Receiver<Result<EventFrame<P::Event>, P::Error>>,
    scope: Option<service_core_rs::CancellationRequestGuard>,
) -> Subscribed<P> {
    let frames = futures::stream::unfold(receiver, |mut receiver| async move {
        let frame = match receiver.recv().await {
            Ok(Some(Ok(frame))) => Ok(frame),
            Ok(Some(Err(error))) => Err(ClientError::Method(error)),
            Ok(None) => return None,
            Err(error) => Err(ClientError::transport(error, false)),
        };
        Some((frame, receiver))
    });
    Subscribed {
        frames: frames.boxed(),
        scope,
    }
}

#[cfg(test)]
mod tests {
    use futures::future::BoxFuture;
    use method_core::ContextError;
    use method_core::Method;
    use serde::Deserialize;
    use serde::Serialize;
    use service_core_rs::CallOrigin;
    use service_core_rs::HttpMetadata;
    use service_core_rs::RequestContext;
    use service_core_rs::ResponseMetadata;

    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct SampleEvent {
        value: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct SubscribeEvents {}
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Echo {
        value: String,
    }

    service_core_rs::service_method!(SubscribeEvents => stream SampleEvent, ContextError, "org.example.client.subscribeEvents");
    service_core_rs::service_method!(Echo => String, ContextError, query("org.example.client.echo"));

    service_core_rs::declare_service_protocol! {
        enum Protocol => Message {
            unary { Echo(Echo) }
            stream { SubscribeEvents(SubscribeEvents) }
        }
    }

    struct Route;
    impl InlineRoute<Protocol> for Route {
        fn route_inline(self: Arc<Self>, message: Message) -> BoxFuture<'static, ()> {
            Box::pin(async move {
                match message {
                    Message::Echo(message) => {
                        drop(
                            message
                                .tx
                                .send(Ok(ResponseEnvelope {
                                    output: message.inner.params.value,
                                    metadata: ResponseMetadata {
                                        etag: Some("client-only".into()),
                                        ..ResponseMetadata::default()
                                    },
                                }))
                                .await,
                        );
                    }
                    Message::SubscribeEvents(message) => {
                        message
                            .tx
                            .send(Ok(EventFrame::Open(ResponseMetadata::default())))
                            .await
                            .unwrap();
                        message
                            .tx
                            .send(Ok(EventFrame::Event(SampleEvent {
                                value: "client-only".into(),
                            })))
                            .await
                            .unwrap();
                        message.tx.send(Ok(EventFrame::End)).await.unwrap();
                    }
                }
            })
        }
    }

    #[tokio::test]
    async fn protocol_and_direct_client_need_no_server_dependencies() {
        let client =
            Client::<Protocol>::new(Transport::direct(Arc::new(Route), CallOrigin::LocalNode));
        assert_eq!(Protocol::METHODS.unary, &[Echo::XRPC]);
        assert_eq!(Protocol::METHODS.stream, &[SubscribeEvents::XRPC]);
        assert_eq!(Echo::XRPC.output_schema, "String");
        assert_eq!(SubscribeEvents::XRPC.output_schema, "SampleEvent");
        assert_eq!(
            client
                .call_with_metadata(Envelope::with_metadata(
                    RequestContext::root(),
                    HttpMetadata::default(),
                    Echo {
                        value: "typed".into()
                    }
                ))
                .await
                .unwrap(),
            ResponseEnvelope {
                output: "typed".to_owned(),
                metadata: ResponseMetadata {
                    etag: Some("client-only".into()),
                    ..ResponseMetadata::default()
                },
            }
        );
        let mut events = client
            .subscribe(RequestContext::root(), SubscribeEvents {})
            .await
            .unwrap();
        assert_eq!(
            events.recv().await.unwrap(),
            Some(SampleEvent {
                value: "client-only".into()
            })
        );
        assert_eq!(events.recv().await.unwrap(), None);
    }

    /// Takes every request and never answers, so only the transport's deadline can end a call.
    struct Silent;
    impl InlineRoute<Protocol> for Silent {
        fn route_inline(self: Arc<Self>, message: Message) -> BoxFuture<'static, ()> {
            Box::pin(async move {
                let _held = message;
                std::future::pending::<()>().await;
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_transport_enforces_the_deadline_the_client_does_not() {
        let client =
            Client::<Protocol>::new(Transport::direct(Arc::new(Silent), CallOrigin::LocalNode));
        let context = RequestContext::root().with_time_budget(std::time::Duration::from_secs(5));
        let started = tokio::time::Instant::now();
        let error = client
            .call(
                context.clone(),
                Echo {
                    value: "never".into(),
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ClientError::Method(ContextError::DeadlineExceeded)
        ));
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(5));

        let error = client
            .subscribe(context, SubscribeEvents {})
            .await
            .expect_err("a spent budget fails the open");
        assert!(matches!(
            error,
            ClientError::Method(ContextError::DeadlineExceeded)
        ));
    }

    /// A remote that must stay unused.
    struct Unreachable;
    impl RemoteXrpc for Unreachable {
        fn send(
            &self,
            request: XrpcRequest,
        ) -> BoxFuture<'_, Result<XrpcResponse, HttpTransportError>> {
            panic!("a refused subscription was sent: {request:?}")
        }
    }

    #[tokio::test]
    async fn subscribing_over_a_remote_transport_is_refused_before_anything_is_sent() {
        let client = Client::<Protocol>::new(Transport::remote(Unreachable));
        let error = client
            .subscribe(RequestContext::root(), SubscribeEvents {})
            .await
            .expect_err("a remote transport carries no event stream");
        assert!(
            matches!(
                &error,
                ClientError::Transport { message, outcome_unknown: false }
                    if message.contains(SubscribeEvents::XRPC.nsid)
            ),
            "{error:?}"
        );
    }
}
