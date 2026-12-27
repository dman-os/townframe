use std::sync::Arc;

use futures::StreamExt;
use futures::future::BoxFuture;
use irpc::Channels;
use irpc::Service;
use irpc::WithChannels;
use method_core::ContextError;
use method_core::Method;
use method_core::Subscription;
use method_core::Unary;
use service_client_core_rs::transport::InlineRoute;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::admission::Admission;
use crate::context::RequestContext;
use crate::lifecycle::Spawner;
use crate::lifecycle::StopToken;
use crate::middleware::Handler;
use crate::operation::Envelope;
use crate::operation::EventReply;
use crate::operation::Reply;
use crate::operation::TransportContext;
use crate::xrpc::XrpcRegistrationError;
use crate::xrpc::XrpcRouter;

tokio::task_local! {
    /// Set while a host's handler runs: a call made on such a task is a nested hop of a request
    /// already being served, not a fresh one.
    static SERVING: ();
}

#[derive(Clone)]
pub enum Dispatch {
    Inline,
    Admitted {
        admission: Arc<Admission>,
        spawner: Spawner,
    },
}

pub struct Host<H> {
    handler: H,
    spawner: Spawner,
}

impl<H: Send + Sync + 'static> Host<H> {
    pub fn new(handler: H) -> (Arc<Self>, StopToken) {
        let (stop, spawner) = StopToken::new();
        (Arc::new(Self { handler, spawner }), stop)
    }

    fn request_span<P: Method>(request: &Envelope<P>) -> tracing::Span {
        let span = tracing::info_span!("service.call", nsid = P::XRPC.nsid, request_id = %request.context.request_id, worker = P::XRPC.nsid); // INSTR worker=nsid so the census keys service calls by operation
        if let Some(parent) = request.context.trace.parent() {
            match span.set_parent(parent) {
                Ok(())
                | Err(
                    tracing_opentelemetry::SetParentError::LayerNotFound
                    | tracing_opentelemetry::SetParentError::SpanDisabled,
                ) => {}
                Err(tracing_opentelemetry::SetParentError::AlreadyStarted) => {
                    panic!("new service span was already started")
                }
            }
        }
        span
    }

    /// Serves `request` where it entered: the XRPC router's and the direct transport's entry.
    ///
    /// A request made from inside a handler of any host is a nested hop of a request already
    /// being served, and runs inline on that handler's task. Any other request (from the wire, a
    /// test, or an in-process library such as the CLI's client) is fresh, and runs on a task of
    /// this host's own, so its chain of in-process hops starts at the base of a fresh stack
    /// rather than on whatever stack the caller was polled on. One incoming request is thus one
    /// spawn however many services it passes through. Dropping the caller aborts that task, as
    /// it would drop an inline handler.
    pub async fn invoke<P>(
        self: &Arc<Self>,
        request: Envelope<P>,
    ) -> Result<crate::ResponseEnvelope<P::Output>, P::Error>
    where
        P: Method,
        H: Handler<P>,
    {
        let span = Self::request_span(&request);
        self.serve(request, span).await
    }

    /// [`Host::invoke`] under a span the caller keeps (a subscription pumps under it too).
    async fn serve<P>(
        self: &Arc<Self>,
        request: Envelope<P>,
        span: tracing::Span,
    ) -> Result<crate::ResponseEnvelope<P::Output>, P::Error>
    where
        P: Method,
        H: Handler<P>,
    {
        if SERVING.try_with(|()| ()).is_ok() {
            return self.invoke_inner(request).instrument(span).await;
        }
        let host = Arc::clone(self);
        let Some(task) = self
            .spawner
            .spawn(async move { host.invoke_inner(request).await }.instrument(span))
        else {
            return Err(ContextError::Cancelled.into());
        };
        match n0_future::task::AbortOnDropHandle::new(task).await {
            Ok(result) => result,
            Err(error) => match error.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                // The runtime is shutting down and cancelled the task.
                Err(_) => Err(ContextError::Cancelled.into()),
            },
        }
    }

    async fn invoke_inner<P>(
        &self,
        request: Envelope<P>,
    ) -> Result<crate::ResponseEnvelope<P::Output>, P::Error>
    where
        P: Method,
        H: Handler<P>,
    {
        let _tracked = self.spawner.track().ok_or(ContextError::Cancelled)?;
        request.context.validate()?;
        let context = request.context.clone();
        // The handler's future is boxed here, at the one point every call passes through. Left
        // inline, it would be a field of this future, of `invoke`'s, of `unary`'s and of the
        // protocol's `route` block, and each of those poll frames would carry a temporary of its
        // full size while constructing it. A handler that calls another service through a direct
        // client nests that chain once per hop, and in a debug build three in-process hops were
        // enough to overflow a 2 MiB test thread.
        //
        // It is boxed as a `dyn Future + Send`, not its concrete type, so proving this call
        // `Send` (which spawning a fresh request requires) stops here instead of looking through
        // every hop the handler makes: through dispatch, that proof overflowed the trait solver.
        let call: BoxFuture<'_, Result<crate::ResponseEnvelope<P::Output>, P::Error>> =
            Box::pin(self.handler.call(request));
        // The handler is polled first: a result that is ready in the same poll as a cancel or the
        // deadline is the call's outcome, not discarded for a `Cancelled` the caller would have to
        // treat as unknown.
        tokio::select! {
            biased;
            result = SERVING.scope((), call) => result,
            _ = self.spawner.cancelled() => Err(ContextError::Cancelled.into()),
            _ = context.cancellation.cancelled() => Err(ContextError::Cancelled.into()),
            _ = context.expired() => Err(ContextError::DeadlineExceeded.into()),
        }
    }

    async fn invoke_owned<P>(
        &self,
        request: Envelope<P>,
        owner: &Spawner,
    ) -> Result<crate::ResponseEnvelope<P::Output>, P::Error>
    where
        P: Method,
        H: Handler<P>,
    {
        // The call is polled first for the same reason as in `invoke_inner`.
        tokio::select! {
            biased;
            result = self.invoke_inner(request) => result,
            _ = owner.cancelled() => Err(ContextError::Cancelled.into()),
        }
    }

    pub async fn unary<P, Proto>(
        self: Arc<Self>,
        dispatch: Dispatch,
        message: WithChannels<Envelope<P>, Proto>,
    ) where
        P: Unary,
        Proto: Service,
        Envelope<P>: Channels<Proto, Tx = Reply<P>>,
        H: Handler<P>,
    {
        let parent = message.span.clone();
        let WithChannels {
            inner: request, tx, ..
        } = message;
        check_in_process_transport(&dispatch, request.transport());
        async move {
            match dispatch {
                Dispatch::Inline => { drop(tx.send(self.invoke(request).await).await); }
                Dispatch::Admitted { admission, spawner } => {
                    // An IRPC queue is same-node, so the reply sender is a tokio oneshot, whose
                    // `closed` resolves when the caller drops its receiver; irpc's own sender has
                    // no such signal. A remote (boxed) sender here is a programming error.
                    let mut tx: tokio::sync::oneshot::Sender<_> = tx
                        .try_into()
                        .expect("an IRPC adapter serves a same-node queue, whose replies are tokio oneshots");
                    let request = request.for_receiver();
                    // The sends below fail only when the caller has already left.
                    let permit = tokio::select! {
                        biased;
                        _ = spawner.cancelled() => { drop(tx.send(Err(ContextError::Cancelled.into()))); return; }
                        _ = request.context.cancellation.cancelled() => { drop(tx.send(Err(ContextError::Cancelled.into()))); return; }
                        _ = request.context.expired() => { drop(tx.send(Err(ContextError::DeadlineExceeded.into()))); return; }
                        () = tx.closed() => return,
                        permit = admission.acquire_unary() => permit,
                    };
                    let registration = match admission.register_cancellation(request.context.cancellation.clone()) {
                        Ok(registration) => registration,
                        Err(error) => { drop(tx.send(Err(error.into()))); return; }
                    };
                    let activity = admission.activity();
                    let admitted = activity.admitted();
                    let spawned = activity.spawned();
                    let owner = spawner.clone();
                    let span = Self::request_span(&request);
                    let _task = spawner.spawn(async move {
                        let (_permit, _admitted, _spawned, _registration) = (permit, admitted, spawned, registration);
                        let _active = activity.active();
                        // A caller that drops its call cancels the handler, as dropping the future
                        // does on a direct call and resetting the stream does on XRPC. The handler
                        // is polled first, so a result ready in the same poll is still sent.
                        let result = tokio::select! {
                            biased;
                            result = self.invoke_owned(request, &owner) => result,
                            () = tx.closed() => return,
                        };
                        drop(tx.send(result));
                    }.instrument(span));
                }
            }
        }.instrument(parent).await;
    }

    pub async fn stream<P, Proto>(
        self: Arc<Self>,
        dispatch: Dispatch,
        message: WithChannels<Envelope<P>, Proto>,
    ) where
        P: Subscription,
        Proto: Service,
        Envelope<P>: Channels<Proto, Tx = EventReply<P>>,
        H: Handler<P>,
    {
        let parent = message.span.clone();
        let WithChannels {
            inner: request, tx, ..
        } = message;
        check_in_process_transport(&dispatch, request.transport());
        async move {
            match dispatch {
                Dispatch::Inline => {
                    let context = request.context.clone();
                    let span = Self::request_span(&request);
                    let response = match self.serve(request, span.clone()).await {
                        Ok(response) => response,
                        Err(error) => {
                            drop(tx.try_send(Err(error)).await);
                            return;
                        }
                    };
                    let owner = self.spawner.clone();
                    let _task = self
                        .spawner
                        .spawn(pump::<P>(response, tx, context, owner).instrument(span));
                }
                Dispatch::Admitted { admission, spawner } => {
                    let request = request.for_receiver();
                    let Some(permit) = admission.try_acquire_stream() else {
                        drop(
                            tx.try_send(Err(ContextError::StreamCapacityExceeded {
                                limit: admission.max_stream_pumps(),
                            }
                            .into()))
                                .await,
                        );
                        return;
                    };
                    let registration = match admission
                        .register_cancellation(request.context.cancellation.clone())
                    {
                        Ok(registration) => registration,
                        Err(error) => {
                            drop(tx.try_send(Err(error.into())).await);
                            return;
                        }
                    };
                    let pump_guard = admission.activity().stream_pump();
                    let owner = spawner.clone();
                    let span = Self::request_span(&request);
                    let _task = spawner.spawn(
                        async move {
                            let (_permit, _pump_guard, _registration) =
                                (permit, pump_guard, registration);
                            let context = request.context.clone();
                            let response = match self.invoke_owned(request, &owner).await {
                                Ok(response) => response,
                                Err(error) => {
                                    drop(tx.try_send(Err(error)).await);
                                    return;
                                }
                            };
                            pump::<P>(response, tx, context, owner).await;
                        }
                        .instrument(span),
                    );
                }
            }
        }
        .instrument(parent)
        .await;
    }
}

/// Asserts that an in-process request was stamped by the client kind its dispatch implies:
/// `Transport::direct` for inline routing, `Transport::irpc` for an admitted IRPC queue. Both
/// stamp the origin their caller states, which is how an in-process call says where it comes
/// from; a message that reaches a host without one was built around the client.
fn check_in_process_transport(dispatch: &Dispatch, transport: &TransportContext) {
    match (dispatch, transport) {
        (Dispatch::Inline, TransportContext::Direct { .. })
        | (Dispatch::Admitted { .. }, TransportContext::Irpc { .. }) => {}
        (Dispatch::Inline, other) => {
            panic!(
                "an inline call must come from a direct client, which states its origin; got {other:?}"
            )
        }
        (Dispatch::Admitted { .. }, other) => {
            panic!(
                "an IRPC call must come from an IRPC client, which states its origin; got {other:?}"
            )
        }
    }
}

/// Delivers a subscription's frames to `tx` until the stream ends, the receiver closes, the
/// owner stops, or the request is cancelled or runs out of budget; the last two end it with a
/// terminal error frame. Every transport's stream is pumped here.
async fn pump<P: Subscription>(
    response: crate::ResponseEnvelope<P::Output>,
    tx: EventReply<P>,
    context: RequestContext,
    owner: Spawner,
) {
    let crate::ResponseEnvelope {
        output: mut stream,
        metadata,
    } = response;
    let delivery = async {
        if tx
            .send(Ok(crate::EventFrame::Open(metadata)))
            .await
            .is_err()
        {
            return;
        }
        while let Some(item) = stream.next().await {
            let terminal = item.is_err();
            if tx.send(item.map(crate::EventFrame::Event)).await.is_err() || terminal {
                return;
            }
        }
        drop(tx.send(Ok(crate::EventFrame::End)).await);
    };
    let terminal = tokio::select! {
        biased;
        _ = owner.cancelled() => Some(ContextError::Cancelled),
        _ = context.cancellation.cancelled() => Some(ContextError::Cancelled),
        _ = context.expired() => Some(ContextError::DeadlineExceeded),
        _ = tx.closed() => None,
        () = delivery => None,
    };
    drop(stream);
    if let Some(error) = terminal {
        drop(tx.try_send(Err(error.into())).await);
    }
}

/// Binds a protocol's message routing and HTTP mounting to a handler stack.
pub trait Route<H>: Service {
    fn route(
        host: Arc<Host<H>>,
        dispatch: Dispatch,
        message: Self::Message,
    ) -> BoxFuture<'static, ()>;
    /// Registers the protocol's unary methods on `router`, and leaves its `stream` methods out.
    ///
    /// An XRPC exchange is one HTTP request and one response, so nothing here carries an event
    /// stream: a stream method is reached in process or over IRPC only ([`Route::route`]). It is
    /// left out rather than refused so that a protocol with one still serves its unary methods.
    /// The router never hears of it, so a call to one is answered as for any NSID the router does
    /// not serve: `UnknownMethod`, or whatever its fallback says.
    fn mount(router: &mut XrpcRouter, host: Arc<Host<H>>) -> Result<(), XrpcRegistrationError>;
}

#[macro_export]
macro_rules! service_protocol {
    ($vis:vis enum $protocol:ident => $message:ident {
        unary { $( $variant:ident($params:ty) ),* $(,)? }
        stream { $( $stream_variant:ident($stream_params:ty) ),* $(,)? }
    }) => {
        $crate::declare_service_protocol! {
            $vis enum $protocol => $message {
                unary { $( $variant($params) ),* }
                stream { $( $stream_variant($stream_params) ),* }
            }
        }
        impl<H> $crate::Route<H> for $protocol
        where H: Send + Sync + 'static $(+ $crate::Handler<$params>)* $(+ $crate::Handler<$stream_params>)* {
            fn route(host: std::sync::Arc<$crate::Host<H>>, dispatch: $crate::Dispatch, message: $message) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
                // One box per arm, not one `async` block over every arm: see `bind_service_protocol!`.
                match message {
                    $( $message::$variant(message) => Box::pin(host.unary(dispatch, message)), )*
                    $( $message::$stream_variant(message) => Box::pin(host.stream(dispatch, message)), )*
                }
            }
            fn mount(router: &mut $crate::XrpcRouter, host: std::sync::Arc<$crate::Host<H>>) -> Result<(), $crate::xrpc::XrpcRegistrationError> {
                $( router.mount::<$params, H>(std::sync::Arc::clone(&host))?; )*
                Ok(())
            }
        }
    };
}

pub trait ServerBinding<Proto: Service>: InlineRoute<Proto> + 'static {
    fn route(
        self: Arc<Self>,
        dispatch: Dispatch,
        message: Proto::Message,
    ) -> BoxFuture<'static, ()>;
    /// Registers the protocol's unary methods on `router` and leaves its `stream` methods out, as
    /// [`Route::mount`] does and for the same reason: XRPC carries no event stream.
    fn mount(router: &mut XrpcRouter, binding: Arc<Self>) -> Result<(), XrpcRegistrationError>;
}

impl<H, Proto> ServerBinding<Proto> for Host<H>
where
    H: Send + Sync + 'static,
    Proto: Route<H>,
{
    fn route(
        self: Arc<Self>,
        dispatch: Dispatch,
        message: Proto::Message,
    ) -> BoxFuture<'static, ()> {
        Proto::route(self, dispatch, message)
    }

    fn mount(router: &mut XrpcRouter, binding: Arc<Self>) -> Result<(), XrpcRegistrationError> {
        Proto::mount(router, binding)
    }
}

#[macro_export]
macro_rules! bind_service_protocol {
    ($vis:vis struct $binding:ident for $protocol:path => $message:path {
        unary { $( $variant:ident($params:ty) ),* $(,)? }
        stream { $( $stream_variant:ident($stream_params:ty) ),* $(,)? }
    }) => {
        $vis struct $binding<H>(std::sync::Arc<$crate::Host<H>>);

        impl<H> $binding<H> {
            pub fn new(host: std::sync::Arc<$crate::Host<H>>) -> std::sync::Arc<Self> {
                std::sync::Arc::new(Self(host))
            }
        }

        impl<H> $crate::__client_core::transport::InlineRoute<$protocol> for $binding<H>
        where H: Send + Sync + 'static $(+ $crate::Handler<$params>)* $(+ $crate::Handler<$stream_params>)* {
            fn route_inline(self: std::sync::Arc<Self>, message: $message) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
                <Self as $crate::ServerBinding<$protocol>>::route(self, $crate::Dispatch::Inline, message)
            }
        }

        impl<H> $crate::ServerBinding<$protocol> for $binding<H>
        where H: Send + Sync + 'static $(+ $crate::Handler<$params>)* $(+ $crate::Handler<$stream_params>)* {
            fn route(self: std::sync::Arc<Self>, dispatch: $crate::Dispatch, message: $message) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
                use $message as Message;
                // Each arm boxes its own operation's future rather than one `async` block
                // awaiting whichever arm matched: a debug build gives every arm of such a block
                // its own stack slot, so its poll frame was the sum of all the protocol's
                // operation futures (228 KB for the drawer service) on every hop.
                let host = std::sync::Arc::clone(&self.0);
                match message {
                    $( Message::$variant(message) => Box::pin(host.unary(dispatch, message)), )*
                    $( Message::$stream_variant(message) => Box::pin(host.stream(dispatch, message)), )*
                }
            }

            fn mount(router: &mut $crate::XrpcRouter, binding: std::sync::Arc<Self>) -> Result<(), $crate::xrpc::XrpcRegistrationError> {
                let host = &binding.0;
                $( router.mount::<$params, H>(std::sync::Arc::clone(host))?; )*
                Ok(())
            }
        }
    };
}

impl<H, Proto> InlineRoute<Proto> for Host<H>
where
    H: Send + Sync + 'static,
    Proto: Route<H>,
{
    fn route_inline(self: Arc<Self>, message: Proto::Message) -> BoxFuture<'static, ()> {
        Proto::route(self, Dispatch::Inline, message)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::task::Poll;

    use method_core::XrpcMethod;

    use super::*;
    use crate::EventFrame;
    use crate::ResponseEnvelope;
    use crate::ResponseMetadata;
    use crate::sample::SampleEvent;
    use crate::sample::SubscribeEvents;

    #[derive(Debug, serde::Serialize, serde::Deserialize)]
    struct Race;

    impl Method for Race {
        type Output = ();
        type Error = ContextError;
        const XRPC: XrpcMethod = XrpcMethod::query("org.example.race.get");
    }

    /// Pending until its flag is set, then done. A test sets the flag together with a cancel
    /// between two polls, so the host's next poll finds both ready.
    struct Racer(Arc<AtomicBool>);

    impl Handler<Race> for Racer {
        fn call(
            &self,
            _: Envelope<Race>,
        ) -> impl Future<Output = Result<ResponseEnvelope<()>, ContextError>> + Send {
            let ready = Arc::clone(&self.0);
            std::future::poll_fn(move |_| {
                if ready.load(Ordering::Acquire) {
                    Poll::Ready(Ok(ResponseEnvelope::from(())))
                } else {
                    Poll::Pending
                }
            })
        }
    }

    #[tokio::test]
    async fn a_result_ready_in_the_same_poll_as_a_cancel_wins() {
        // The request's own cancellation, which every call watches. The call is a nested hop
        // (inside `SERVING`), which runs inline: a fresh call runs on a task of the host's own,
        // whose first poll comes after the cancel and is refused by `validate`, as it should be.
        let ready = Arc::new(AtomicBool::new(false));
        let (host, stop) = Host::new(Racer(Arc::clone(&ready)));
        let context = RequestContext::root();
        let mut call =
            std::pin::pin!(SERVING.scope((), host.invoke(Envelope::new(context.clone(), Race))));
        assert!(futures::poll!(&mut call).is_pending());
        ready.store(true, Ordering::Release);
        context.cancel();
        assert_eq!(call.await, Ok(ResponseEnvelope::from(())));
        stop.stop().await;

        // The owner of an admitted call, its IRPC adapter, stopping. The owner tracks nothing
        // here, so stopping it only cancels.
        let ready = Arc::new(AtomicBool::new(false));
        let (host, stop) = Host::new(Racer(Arc::clone(&ready)));
        let (owner_stop, owner) = StopToken::new();
        let mut call =
            std::pin::pin!(host.invoke_owned(Envelope::new(RequestContext::root(), Race), &owner));
        assert!(futures::poll!(&mut call).is_pending());
        ready.store(true, Ordering::Release);
        owner_stop.stop().await;
        assert_eq!(call.await, Ok(ResponseEnvelope::from(())));
        stop.stop().await;
    }

    #[tokio::test]
    async fn finite_subscription_delivers_end_after_all_events() {
        let event = SampleEvent {
            source_revision: 1,
            service_revision: 1,
            value: "one".into(),
        };
        let metadata = ResponseMetadata {
            etag: Some("revision-1".into()),
            ..ResponseMetadata::default()
        };
        let (sender, mut receiver) = irpc::channel::mpsc::channel(3);
        let (stop, spawner) = StopToken::new();
        pump::<SubscribeEvents>(
            ResponseEnvelope {
                output: Box::pin(futures::stream::iter([Ok(event.clone())])),
                metadata: metadata.clone(),
            },
            sender,
            RequestContext::root(),
            spawner,
        )
        .await;
        assert_eq!(
            receiver.recv().await.unwrap(),
            Some(Ok(EventFrame::Open(metadata)))
        );
        assert_eq!(
            receiver.recv().await.unwrap(),
            Some(Ok(EventFrame::Event(event)))
        );
        assert_eq!(receiver.recv().await.unwrap(), Some(Ok(EventFrame::End)));
        assert_eq!(receiver.recv().await.unwrap(), None);
        stop.stop().await;
    }
}
