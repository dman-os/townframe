# Public API of `big_dispatch_router`

Written by `cargo x guardrails api --package big_dispatch_router --bless`.

External crates in signatures: `serde_json`, `tokio`.

## big_dispatch_router

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    pub authorization: Authorization,
    pub actor: Uuid7,
    pub scope: Option<DispatchScope>,
}

pub struct Contract { /* private fields */ }
impl Contract {
    pub fn compiled(&self) -> &MethodContract;
}
impl PartialEq for Contract;
impl fmt::Debug for Contract;

#[derive(Debug, thiserror::Error)]
pub struct ContractError {
    pub nsid: String,
    pub source: big_cabinet_core::datum::LexiconAdmissionError,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LexiconSource {
    pub file: Value,
    pub carried: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Operation {
    pub kind: Option<OperationKind>,
    pub lexicon: Option<LexiconSource>,
    pub privileged: bool,
    pub input: Encoding,
    pub output: Encoding,
    pub input_mime: Option<Arc<str>>,
    pub output_mime: Option<Arc<str>>,
    pub local_only: bool,
}
impl Operation {
    pub fn unchecked(kind: Option<OperationKind>) -> Self;
    pub fn declared(kind: Option<OperationKind>, lexicon: LexiconSource) -> Self;
}

pub trait Provider: Send + Sync {
    async fn call(
        &self,
        caller: &Caller,
        operation: &str,
        request: &RequestContext,
        context: &InvocationContext,
        input: Value,
        body: Option<Body>,
    ) -> Result<Body, ProviderError>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProviderEntry {
    pub provider_id: String,
    pub operation_kind: Option<OperationKind>,
    pub privileged: bool,
    pub input: Encoding,
    pub output: Encoding,
    pub input_mime: Option<Arc<str>>,
    pub output_mime: Option<Arc<str>>,
    pub local_only: bool,
    pub state: ProviderState,
    pub contract: Option<Arc<Contract>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderError {
    InvalidInput(String),
    Failed { status: u16, body: Value },
}

#[derive(Clone)]
pub enum ProviderKind {
    BuiltIn(Arc<dyn Provider>),
    Executor { kind: &'static str, provider: Arc<dyn Provider> },
}
impl ProviderKind {
    pub fn provider(&self) -> &Arc<dyn Provider>;
}
impl PartialEq for ProviderKind;
impl fmt::Debug for ProviderKind;

#[derive(Debug, Clone, PartialEq)]
pub enum ProviderState {
    Ready(ProviderKind),
    NotReady(Readiness),
}
impl ProviderState {
    pub fn readiness(&self) -> Readiness;
}

pub struct Router { /* private fields */ }
impl Router {
    pub fn follow_claims(&self) -> watch::Receiver<u64>;
    pub fn retire_claims(&self);
    pub fn resolve(&self, nsid: &str) -> Result<Arc<ProviderEntry>, DispatchError>;
    pub fn claimants(&self, nsid: &str) -> Vec<String>;
    pub fn set_routes(&self, routes: BTreeMap<String, Route>);
    pub fn routes(&self) -> BTreeMap<String, Route>;
    pub fn operations_of(&self, provider_id: &str) -> Vec<String>;
    pub fn register(
        &self,
        provider_id: &str,
        operations: impl IntoIterator<Item = (String, Operation)>,
        state: ProviderState,
    ) -> Result<(), ContractError>;
    pub fn unbind(&self, provider_id: &str);
}
impl Default for Router;

#[derive(Default)]
pub struct ServiceProvider { /* private fields */ }
impl ServiceProvider {
    pub fn serve<Proto>(mut self, client: &Client<Proto>) -> Self
    where
        Proto: Protocol + Send + Sync + 'static;
    pub fn except(mut self, nsid: &str) -> Self;
    pub fn register(self, router: &Router, provider_id: &str);
}
impl Provider for ServiceProvider;
```
