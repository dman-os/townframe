# Public API of `big_blobs_core`

Written by `cargo x guardrails api --package big_blobs_core --bless`.

External crates in signatures: none.

## Methods

```rust
// Errors: Denied, NotFound, Lost, TooLarge, Unreadable, RangeNotSatisfiable, InvalidInput, Storage
procedure org.example.daybook.blobs.importFile(capability: String, Bytes<application/x-descriptors>) -> ImportFileOutput; // unstable
procedure org.example.daybook.blobs.mintCapability(MintBlobsCapability) -> Capability; // unstable
procedure org.example.daybook.blobs.put(capability: String, Bytes<*/*>) -> BlobInfo; // unstable
query org.example.daybook.blobs.read(blobId: String, capability: String) -> Bytes<*/*>; // unstable
procedure org.example.daybook.blobs.stat(StatBlob) -> BlobStat; // unstable

struct BlobInfo {
    blobId: String,
    lengthOctets: u64,
}

struct BlobStat {
    info?: Option<BlobInfo>,
}

struct BlobsScope {
    drawers?: unknown,
    put?: bool,
    read?: Vec<String>,
}

struct Capability {
    capabilityId: String,
    issuerId: String,
    object: String,
    rights: Rights,
    subject?: Option<String>,
}

struct ImportFileOutput {
    results: Vec<ImportFileResult>,
}

struct ImportFileRefusal {
    code: "tooLarge" | "unreadable" | "invalidInput" | "storage",
    limitOctets?: u64,
    reason?: String,
}

struct ImportFileResult {
    error?: ImportFileRefusal,
    info?: BlobInfo,
    kind: "imported" | "refused",
}

struct MintBlobsCapability {
    capability?: Option<String>,
    rights: Rights,
    scope: BlobsScope,
    subject?: Option<String>,
}

type Rights = Vec<String>;

struct StatBlob {
    blobId: String,
    capability: String,
}
```

## Datums

```rust
// org.example.daybook.blob, unstable
struct Blob {
    digest: String,
    inline?: Option<Vec<u8>>, // x-automerge "list"
    lengthOctets: u64,
    mime: String,
    urls?: Option<Vec<String>>,
}

// org.example.daybook.blobPin, unstable
struct BlobPin {
    lengthOctets: u64,
}

// org.example.daybook.cipherBlob, unstable
struct CipherBlob {
    contentEncoding: String,
    encodingParameters: Rfc8188EncodingParameters,
    keyRef: String,
    keyRefHeads: Vec<String>,
    representation: Representation,
}

// org.example.daybook.jwk, unstable
struct Jwk {
    kty: String,
}

struct Representation {
    digest: String,
    lengthOctets: u64,
}

struct Rfc8188EncodingParameters {
    padding: String,
    recordSize: u64,
}
```

## big_blobs_core

```rust
pub use datum::Blob;
pub use datum::BlobPin;
pub use datum::CipherBlob;
pub use datum::Jwk;
pub use datum::Representation;
pub use datum::Rfc8188EncodingParameters;
pub use datum::UNIVERSE;
pub use datum::declarations;
pub use protocol::BlobInfo;
pub use protocol::BlobStat;
pub use protocol::BlobsError;
pub use protocol::BlobsMessage;
pub use protocol::BlobsProtocol;
pub use protocol::BlobsScope;
pub use protocol::ImportFile;
pub use protocol::ImportFileOutput;
pub use protocol::ImportFileRefusal;
pub use protocol::ImportFileResult;
pub use protocol::MAX_PUT_OCTETS;
pub use protocol::MintBlobsCapability;
pub use protocol::PutBlob;
pub use protocol::ReadBlob;
pub use protocol::StatBlob;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlobId(_);
impl BlobId {
    pub const fn new(digest: [u8; 32]) -> Self;
    pub const fn to_bytes32(&self) -> [u8; 32];
    pub fn digest_str(&self) -> String;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for BlobId;
impl FromStr for BlobId;
impl Serialize for BlobId;
impl TryFrom<&ObjKey> for BlobId;
impl fmt::Debug for BlobId;
impl fmt::Display for BlobId;
impl<'de> Deserialize<'de> for BlobId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub struct BlobIdDecodeError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlobUrl(_);
impl BlobUrl {
    pub const fn new(id: BlobId) -> Self;
    pub const fn id(&self) -> BlobId;
}
impl FromStr for BlobUrl;
impl fmt::Display for BlobUrl;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BlobUrlError {
    NotABlobUrl,
    Hint,
    Digest(BlobIdDecodeError),
}
```

## big_blobs_core::datum

```rust
pub static UNIVERSE: LazyLock<Universe> = _;

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Blob {
    pub mime: String,
    pub length_octets: u64,
    pub digest: String,
    pub inline: Option<Vec<u8>>,
    pub urls: Option<Vec<String>>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BlobPin {
    pub length_octets: u64,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CipherBlob {
    pub representation: Representation,
    pub content_encoding: String,
    pub key_ref: String,
    pub key_ref_heads: Vec<String>,
    pub encoding_parameters: Rfc8188EncodingParameters,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daybook")]
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Jwk {
    pub kty: String,
    pub members: Extra,
}
impl std::fmt::Debug for Jwk;

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Representation {
    pub digest: String,
    pub length_octets: u64,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Rfc8188EncodingParameters {
    pub record_size: u64,
    pub padding: String,
    pub extra: Extra,
}

pub fn declarations() -> Universe;
```

## big_blobs_core::protocol

```rust
pub const MAX_PUT_OCTETS: u64 = _;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobInfo {
    pub blob_id: BlobId,
    pub length_octets: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobStat {
    pub info: Option<BlobInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum BlobsError {
    Context(ContextError),
    Denied,
    NotFound,
    Lost,
    TooLarge { limit_octets: u64 },
    Unreadable { reason: String },
    RangeNotSatisfiable { total_octets: u64 },
    InvalidInput { reason: String },
    Storage { reason: String },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobsScope {
    pub put: bool,
    pub read: BTreeSet<BlobId>,
    pub drawers: BTreeMap<DocId, DrawerAccess>,
}
impl BlobsScope {
    pub fn covers(&self, other: &Self) -> bool;
    pub fn reading_drawers(&self) -> impl Iterator<Item = &DocId>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportFile {
    pub capability: CapId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportFileOutput {
    pub results: Vec<ImportFileResult>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImportFileRefusal {
    TooLarge { limit_octets: u64 },
    Unreadable { reason: String },
    InvalidInput { reason: String },
    Storage { reason: String },
}
impl From<BlobsError> for ImportFileRefusal;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImportFileResult {
    Imported { info: BlobInfo },
    Refused { error: ImportFileRefusal },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintBlobsCapability {
    pub capability: Option<CapId>,
    pub scope: BlobsScope,
    pub rights: Rights,
    pub subject: Option<Uuid7>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutBlob {
    pub capability: CapId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadBlob {
    pub capability: CapId,
    pub blob_id: BlobId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatBlob {
    pub capability: CapId,
    pub blob_id: BlobId,
}
```
