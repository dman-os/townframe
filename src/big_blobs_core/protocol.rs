use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Capability;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::dmeta::DocId;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::drawer::DrawerAccess;
use method_core::ByteBody;
use method_core::ContextError;
use serde::Deserialize;
use serde::Serialize;

use crate::BlobId;

/// The most one put reads, in octets. A put streams, so this is no memory bound; it is the node's
/// bound on what one upload may cost its store. Going over it is [`BlobsError::TooLarge`].
pub const MAX_PUT_OCTETS: u64 = 4 * 1024 * 1024 * 1024;

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlobInfo {
    pub blob_id: BlobId,
    pub length_octets: u64,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum BlobsError {
    #[error("request context failed: {0}")]
    Context(#[from] ContextError),
    #[error("the presented capability does not permit this operation")]
    Denied,
    #[error("blob is not locally available")]
    NotFound,
    /// The blob was in this node's store when it last ran and the storage has since lost it (a browser
    /// evicted its files), and something that cannot fetch it again holds it: an upload the caller
    /// staged and has not recorded. A pin re-fetches and is answered like any blob not yet here.
    #[error("the blob was lost from this node's storage")]
    Lost,
    /// The item is over the node's size limit for one put (ADR 042 §6). For a batch import this is
    /// the refusal of that item alone.
    #[error("the item is over the {limit_octets} octet limit")]
    TooLarge { limit_octets: u64 },
    /// The body of a put failed while the node read it: the upload was cut off.
    #[error("the body could not be read: {reason}")]
    Unreadable { reason: String },
    /// A read asked for a range that selects no octet of the blob.
    #[error("the range selects nothing of the blob's {total_octets} octets")]
    RangeNotSatisfiable { total_octets: u64 },
    #[error("invalid blob request: {reason}")]
    InvalidInput { reason: String },
    #[error("blob storage failed: {reason}")]
    Storage { reason: String },
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PutBlob {
    pub capability: CapId,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "code")]
pub enum ImportFileRefusal {
    TooLarge {
        #[serde(rename = "limitOctets")]
        limit_octets: u64,
    },
    Unreadable {
        reason: String,
    },
    InvalidInput {
        reason: String,
    },
    Storage {
        reason: String,
    },
}

impl From<BlobsError> for ImportFileRefusal {
    fn from(error: BlobsError) -> Self {
        match error {
            BlobsError::TooLarge { limit_octets } => Self::TooLarge { limit_octets },
            BlobsError::Unreadable { reason } => Self::Unreadable { reason },
            BlobsError::Storage { reason } => Self::Storage { reason },
            error => Self::InvalidInput {
                reason: error.to_string(),
            },
        }
    }
}

/// One item in an `importFile` batch. Refusals are values so a bad descriptor never aborts
/// neighboring imports.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum ImportFileResult {
    Imported { info: BlobInfo },
    Refused { error: ImportFileRefusal },
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportFileOutput {
    pub results: Vec<ImportFileResult>,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportFile {
    pub capability: CapId,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadBlob {
    pub capability: CapId,
    pub blob_id: BlobId,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatBlob {
    pub capability: CapId,
    pub blob_id: BlobId,
}

/// What a minted blobs handle may do: put new bytes, and read (range or stat) the blobs it
/// reaches. A blob is reached by being named in `read`, or by being held in the blob inventory of
/// a drawer in `drawers` that the handle reaches at `Read` or more (mirroring `DocScope.drawers`),
/// so a handle minted ahead of time reads whatever a drawer comes to hold. A drawer reach covers
/// every `blobInventory` meta doc of the drawer, public and sensitive, by kind. There is no
/// read-everything scope. A handle can only be minted with a scope its minter covers, so a scope
/// only ever narrows; the node operator's root capability covers every scope.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BlobsScope {
    #[serde(default)]
    pub put: bool,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub read: BTreeSet<BlobId>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub drawers: BTreeMap<DocId, DrawerAccess>,
}

impl BlobsScope {
    /// Whether every blob `other` reaches is reached here: every named blob is named here, and
    /// every drawer `other` reaches is reached here at equal or higher access.
    pub fn covers(&self, other: &Self) -> bool {
        (self.put || !other.put)
            && other.read.is_subset(&self.read)
            && other
                .drawers
                .iter()
                .all(|(drawer, needed)| self.drawers.get(drawer).is_some_and(|held| held >= needed))
    }

    /// The drawers this scope reaches with enough access to read their blobs.
    pub fn reading_drawers(&self) -> impl Iterator<Item = &DocId> {
        self.drawers
            .iter()
            .filter(|(_, access)| **access >= DrawerAccess::Read)
            .map(|(drawer, _)| drawer)
    }
}

/// Mints a blobs handle for `scope` and `rights`, authorized by the request's `Authorization`
/// credential rather than a body field: the node operator's root capability may mint any scope, and a
/// blobs handle may mint only a subset of its own scope and rights.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintBlobsCapability {
    /// The handle to mint from, a body capability like every resource method's: it must be live,
    /// bound to the presenting actor (ADR 037, #348) and carry `Rights::NARROW`, and the new scope
    /// must be covered by its own. `None` mints from the request's `Authorization` credential
    /// instead, which is how the operator mints any scope and how a service mints for its own actor.
    /// Dispatch hands a service its caller's dispatch handle as that credential, which no service's
    /// domain understands, so a nodule narrows its own handle through this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub scope: BlobsScope,
    pub rights: Rights,
    /// The actor the new handle is bound to; `None` binds it to the presented handle's own
    /// subject. Naming another actor is an introduction: the presented handle needs
    /// `Rights::DELEGATE`, and the actor must be live and a strict descendant of the presented
    /// handle's subject in the actor tree (anyone else is `Escalation`).
    pub subject: Option<Uuid7>,
}

service_core_rs::service_method!(MintBlobsCapability => Capability, BlobsError, procedure("org.example.daybook.blobs.mintCapability"));
// The body of a put is the raw bytes, and the id it returns is the node's own: the node hashes what
// it reads, so a client never asserts one, and putting what the node holds is a cheap no-op that
// returns the same `BlobInfo` (ADR 042 §6). `capability` is a parameter, on the query string over
// HTTP.
service_core_rs::service_method!(PutBlob => BlobInfo, BlobsError, procedure("org.example.daybook.blobs.put"), bytes_input, needs_handle("org.example.daybook.blobs.mintCapability", &["put"]));
service_core_rs::service_method!(ImportFile => ImportFileOutput, BlobsError, procedure("org.example.daybook.blobs.importFile"), descriptors_input, local_only, needs_handle("org.example.daybook.blobs.mintCapability", &["put"]));
// A read answers the blob's raw bytes; `Range` selects part of them (`206 Partial Content`).
service_core_rs::service_method!(ReadBlob => ByteBody, BlobsError, query("org.example.daybook.blobs.read"), bytes_output);
/// The result of [`StatBlob`]: `info` is absent when the blob is not held locally.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlobStat {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub info: Option<BlobInfo>,
}

service_core_rs::service_method!(StatBlob => BlobStat, BlobsError, procedure("org.example.daybook.blobs.stat"));

service_core_rs::declare_service_protocol! {
    pub enum BlobsProtocol => BlobsMessage {
        unary {
            MintBlobsCapability(MintBlobsCapability),
            PutBlob(PutBlob),
            ImportFile(ImportFile),
            ReadBlob(ReadBlob),
            StatBlob(StatBlob)
        }
        stream {}
    }
}
