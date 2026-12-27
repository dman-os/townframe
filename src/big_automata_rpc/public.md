# Public API of `big_automata_rpc`

Written by `cargo x guardrails api --package big_automata_rpc --bless`.

External crates in signatures: none.

## big_automata_rpc

```rust
pub struct PeerRpcClient<R, S> { /* private fields */ }
impl<R, S> PeerRpcClient<R, S> {
    pub fn new(replay: Client<R>, rpc: Client<S>) -> Self;
}
impl<W: Clone> PeerRpcClient<W, W> {
    pub fn over_wire(wire: W) -> Self;
}
impl<R, S> BigSyncRpcClient for PeerRpcClient<R, S>
where
    R: UnaryTransport<UpdateSession> + UnaryTransport<PageSession>
        + UnaryTransport<CloseSession>,
    S: UnaryTransport<PartSummariesRequest> + UnaryTransport<GetChangedBucketsRequest>
        + UnaryTransport<LeafBucketsRequest>;
```

## big_automata_rpc::serve

```rust
pub struct Replay<S> {
    pub service: Arc<ReplayService<S>>,
    pub host: Arc<Host<Arc<ReplayService<S>>>>,
    pub client: Client<ReplayProtocol>,
    pub rpc_client: Client<SyncRpcProtocol>,
}

pub struct ReplayService<S> { /* private fields */ }
impl<S> Handler<CloseSession> for ReplayService<S>
where
    S: PartStoreHost;
impl<S> Handler<GetChangedBucketsRequest> for ReplayService<S>
where
    S: PartStoreHost;
impl<S> Handler<LeafBucketsRequest> for ReplayService<S>
where
    S: PartStoreHost;
impl<S> Handler<PageSession> for ReplayService<S>
where
    S: PartStoreHost;
impl<S> Handler<PartSummariesRequest> for ReplayService<S>
where
    S: PartStoreHost;
impl<S> Handler<UpdateSession> for ReplayService<S>
where
    S: PartStoreHost;

pub fn boot<S>(
    store: S,
    principal_of: impl Fn(
        &RequestContext,
        &TransportContext,
    ) -> Result<PeerKey, ContextError> + Send + Sync + 'static,
) -> (Replay<S>, StopToken)
where
    S: PartStoreHost;
```
