use std::cell::Cell;
use std::rc::Rc;

use big_ndk_testing::NodeCaller;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;

/// The real node applies the first write, then the client loses its reply and cannot reconnect.
#[derive(Clone)]
pub(super) struct LoseWriteReply {
    node: NodeCaller,
    wrote: Rc<Cell<bool>>,
}

impl LoseWriteReply {
    pub(super) fn new(node: NodeCaller) -> Self {
        Self {
            node,
            wrote: Rc::new(Cell::new(false)),
        }
    }
}

impl HttpTransport for LoseWriteReply {
    async fn send(&self, request: XrpcRequest) -> Result<XrpcResponse, HttpTransportError> {
        if !request.path.ends_with(".writeDatums") {
            return self.node.send(request).await;
        }
        if !self.wrote.replace(true) {
            assert!(self.node.send(request).await?.status.is_success());
        }
        Err(HttpTransportError {
            message: "connection lost after range write".into(),
        })
    }
}
