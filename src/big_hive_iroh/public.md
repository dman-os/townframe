# Public API of `big_hive_iroh`

Written by `cargo x guardrails api --package big_hive_iroh --bless`.

External crates in signatures: `iroh`, `keyhive_crypto`.

## big_hive_iroh

```rust
pub const ACCEPT_LIMIT_CODE: u32 = 0xACC;
pub const AS_HEADER: &str = "x-hive-as";
pub const HANDSHAKE_FAILED_CODE: u32 = 0xA5F;
pub const TO_HEADER: &str = "x-hive-to";
pub const UNROUTED_CODE: u32 = 0xA0D;

#[derive(Debug, thiserror::Error)]
pub enum DialError {
    Timeout,
    Connect(iroh::endpoint::ConnectError),
    Closed(ConnectionError),
    Net(NetError),
}

#[derive(Debug, Clone)]
pub struct IrohConnection { /* private fields */ }
impl IrohConnection {
    pub fn ours(&self) -> Identifier;
    pub fn peer(&self) -> Identifier;
    pub fn remote(&self) -> iroh::EndpointId;
    pub fn hive(&self) -> &big_hive::Connection;
    pub async fn ended(&self) -> big_hive::Ended;
    pub fn is_closed(&self) -> bool;
}

pub struct IrohHive<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> IrohHive<D> {
    pub fn new(
        endpoint: Endpoint,
        accepted: Option<Accepted>,
        limits: RouteLimits,
    ) -> Self;
    pub fn add(&self, serving: Arc<ServingNode<D>>);
    pub fn add_with_services(
        &self,
        serving: Arc<ServingNode<D>>,
        mount: impl FnOnce(&mut XrpcRouter),
    );
    pub async fn remove(&self, individual: Identifier) -> Arc<ServingNode<D>>;
    pub fn subduction(&self) -> SubductionHandler<D>;
    pub fn part_store(&self) -> IrohXrpcProtocolHandler;
    pub fn part_store_rpc(
        &self,
        addr: EndpointAddr,
        ours: Identifier,
        theirs: Identifier,
    ) -> PartStoreClient;
    pub fn register(&self, router: RouterBuilder) -> RouterBuilder;
    pub async fn dial(
        &self,
        by: Identifier,
        addr: EndpointAddr,
        to: Identifier,
    ) -> Result<IrohConnection, DialError>;
    pub async fn close(&self, connection: &IrohConnection);
    pub async fn stop(self);
}

pub type PartStoreClient = PeerRpcClient<IrohHttp, IrohHttp>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteLimits {
    pub first_frame_bytes: usize,
    pub first_frame_deadline: Duration,
    pub pending: usize,
    pub handshake_deadline: Duration,
}
impl Default for RouteLimits;

#[derive(Debug, thiserror::Error)]
pub enum RouteRefused {
    Pending,
    Slow,
    Oversized(usize),
    Read(String),
    NotAChallenge,
    Unhosted,
}

#[derive(Clone)]
pub struct SubductionHandler<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> ProtocolHandler for SubductionHandler<D>;
impl<D: SqliteDb> std::fmt::Debug for SubductionHandler<D>;

pub fn session_http(
    endpoint: Endpoint,
    addr: EndpointAddr,
    ours: Identifier,
    theirs: Identifier,
    max_response: usize,
) -> IrohHttp;
```
