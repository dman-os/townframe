# Public API of `big_nodule_wasm`

Written by `cargo x guardrails api --package big_nodule_wasm --bless`.

External crates in signatures: none.

## big_nodule_wasm

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FaultFrame {
    pub func_index: u32,
    pub func_name: Option<String>,
    pub module_offset: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FaultKind {
    Trap,
    Host,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuestFault {
    pub kind: FaultKind,
    pub message: String,
    pub component_hash: BlobId,
    pub frames: Vec<FaultFrame>,
    pub stdout_tail: String,
    pub stderr_tail: String,
}

pub struct WasmExecutor { /* private fields */ }
impl NoduleExecutor for WasmExecutor;

pub async fn boot(
    blobs: Arc<BlobService>,
    working_mounts: Arc<WorkingMounts>,
    dispatch: Client<DispatchProtocol>,
    platform: big_nodule_exec::egress::NetPlatform,
    allow_host_loopback: bool,
) -> Res<(Arc<WasmExecutor>, StopToken)>;
```
