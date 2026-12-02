use futures::future::BoxFuture;
use irpc::Service;
use std::sync::Arc;

/// Routes one protocol message into a host in-process, without a wire. A host implements it so
/// a client can reach it directly (`service_client_native_rs`'s `Transport::Direct`), and the
/// host crate can name the trait without depending on any transport.
pub trait InlineRoute<Proto: Service>: Send + Sync {
    fn route_inline(self: Arc<Self>, message: Proto::Message) -> BoxFuture<'static, ()>;
}
