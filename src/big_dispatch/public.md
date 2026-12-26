# Public API of `big_dispatch`

Written by `cargo x guardrails api --package big_dispatch --bless`.

External crates in signatures: none.

## big_dispatch

```rust
pub const MAX_JSON_BODY_OCTETS: u64 = _;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Anonymous {
    Refused,
    Acts(Authorization),
}

pub struct Dispatch {
    pub host: Arc<Host<DispatchHandler>>,
    pub client: Client<DispatchProtocol>,
    pub router: Arc<Router>,
}

pub struct DispatchConfig {
    pub authority: Client<AuthorityProtocol>,
    pub namespace: Namespace,
}

pub type DispatchHandler = Arc<DispatchService>;

pub struct DispatchService { /* private fields */ }
impl Handler<MintDispatchCapability> for DispatchService;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Edge {
    Tcp,
    Unix,
    Embedded,
    Page,
}

pub fn boot(config: DispatchConfig) -> (Dispatch, StopToken);
pub fn xrpc_router(
    dispatch: Client<DispatchProtocol>,
    anonymous: Anonymous,
    edge: Edge,
) -> XrpcRouter;
```
