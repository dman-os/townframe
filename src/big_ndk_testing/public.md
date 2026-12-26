# Public API of `big_ndk_testing`

Written by `cargo x guardrails api --package big_ndk_testing --bless`.

External crates in signatures: `serde_json`.

## big_ndk_testing

```rust
#[derive(Debug, PartialEq)]
pub enum CallError<E> {
    Method(E),
    Dispatch(DispatchError),
}

#[derive(Clone)]
pub struct CartridgeHandles {
    pub actor: CapId,
    pub routines: BTreeMap<String, RoutineCapabilities>,
}

#[derive(Clone)]
pub struct NodeCaller(_);
impl NodeCaller {
    pub async fn call<M: Unary>(
        &self,
        input: M,
    ) -> Result<M::Output, ClientError<M::Error>>;
    pub async fn call_as<M: Unary>(
        &self,
        authorization: Authorization,
        input: M,
    ) -> Result<M::Output, ClientError<M::Error>>;
}
impl HttpTransport for NodeCaller;

pub struct TestNode { /* private fields */ }
impl TestNode {
    pub fn big_node(&self) -> &BigNode;
    pub fn caller(&self) -> NodeCaller;
    pub fn handles(&self, cartridge_id: &CartridgeId) -> Option<CartridgeHandles>;
    pub async fn call<M: Unary>(
        &self,
        input: M,
    ) -> Result<M::Output, CallError<M::Error>>;
    pub async fn invoke(
        &self,
        operation: &str,
        input: Value,
        context: InvocationContext,
        request: RequestContext,
    ) -> Result<Value, DispatchError>;
    pub async fn enable(&self, cartridge_id: &CartridgeId) -> NoduleRecord;
    pub async fn set_enabled(
        &self,
        cartridge_id: &CartridgeId,
        enabled: bool,
    ) -> NoduleRecord;
    pub async fn grant(
        &self,
        cartridge_id: &CartridgeId,
        methods: DispatchScope,
    ) -> NoduleRecord;
    pub async fn revoke(
        &self,
        cartridge_id: &CartridgeId,
        methods: DispatchScope,
    ) -> NoduleRecord;
    pub async fn stop(self);
}

pub struct TestNodeBuilder { /* private fields */ }
impl TestNodeBuilder {
    pub fn with_nodule<N>(mut self, cartridge: FixtureCartridge, nodule: N) -> Self
    where
        N: big_ndk::Nodule + Clone + Send + 'static;
    pub async fn boot(self) -> TestNode;
}

pub fn node() -> TestNodeBuilder;
```
