//! Collection binding resolution (ADR 031 §11): turning a manifest's collection requests plus
//! the micro's stored binding datum into the handles its factory reads at `initialize`.
//!
//! A micro declares requests per local binding naming a collection *contract*. Configuration
//! is final: a value stored in the binding datum wins, valid or not. Only when it says nothing
//! about a `Configured` request does the manifest's default apply, which binds a contract that
//! exactly one declared collection implements. A request that resolves to nothing leaves the
//! binding unbound; if it was required the micro is not startable until configuration changes.
//!
//! A stored configuration records what it granted (the request's contract and access when the
//! user bound it) and holds only for requests that grant still covers (ADR 028 §3): a package
//! update that widens a request under the same binding name must be configured again, not
//! inherit the old consent.
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use clay_docs::FacetRoute;
use clay_mdk::Access;
use clay_mdk::BindingResolution;
use clay_mdk::CollectionId;
use clay_mdk::LexRef;
use clay_mdk::MicroId;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::Request;
use clay_mdk::host::BoundCollection;
use serde::Deserialize;
use serde::Serialize;

/// The binding datum shares the install datum's document, one facet per micro.
pub(crate) const BINDINGS_TAG: &str = "clay/micro-bindings";

pub(crate) fn bindings_route(micro: &MicroId) -> FacetRoute {
    FacetRoute {
        document: super::INSTALLS_DOCUMENT.into(),
        branch: super::INSTALLS_BRANCH.into(),
        tag: BINDINGS_TAG.into(),
        key_id: micro.as_str().into(),
    }
}

/// One configured binding: the declared collection it is bound to and the request it was
/// bound under, which is what the user consented to. Resolution honors it only while the
/// manifest's current request is covered by `contract` and `access`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct BindingGrant {
    pub collection: CollectionId,
    /// The contract NSID the request named when it was granted.
    pub contract: LexRef,
    pub access: Access,
}

impl BindingGrant {
    /// Grant `collection` to `request`, which names the contract and access being consented to.
    pub fn of(request: &Request, collection: CollectionId) -> Self {
        Self {
            collection,
            contract: request.contract.clone(),
            access: request
                .access
                .clone()
                .expect("a collection request declares an access"),
        }
    }

    /// Whether `request` asks for no more than this grant gave: the same contract, and the
    /// same access or a narrower one (write implies read). A contract is an NSID with no
    /// order, so a different one is a different grant; an access this build does not know is
    /// covered only by itself.
    fn covers(&self, request: &Request) -> bool {
        self.contract == request.contract
            && match &request.access {
                Some(requested) => {
                    *requested == self.access
                        || (self.access == Access::Write && *requested == Access::Read)
                }
                None => false,
            }
    }
}

/// One micro's explicit binding configuration: binding name -> the grant that bound it, or
/// `null` to leave it deliberately unbound. A binding with no entry is up to the manifest's
/// defaults. Unknown fields ride along so a datum written by a newer build survives a rewrite
/// by this one.
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct BindingsDatum {
    pub bindings: BTreeMap<String, Option<BindingGrant>>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

impl BindingsDatum {
    /// Only this crate writes the document, so a malformed datum is a bug.
    pub fn decode(value: serde_json::Value) -> Self {
        serde_json::from_value(value).expect("the bindings facet holds only binding datums")
    }

    pub fn encode(&self) -> serde_json::Value {
        serde_json::to_value(self).expect("a binding datum serializes")
    }
}

/// The declared collections by the contract they implement. A contract may later have several
/// declared instances; today the host mints one instance per contract.
#[derive(Default)]
pub(crate) struct DeclaredCollections(BTreeMap<LexRef, BTreeSet<CollectionId>>);

impl DeclaredCollections {
    pub fn declare(&mut self, contract: &LexRef, collection: &CollectionId) {
        self.0
            .entry(contract.clone())
            .or_default()
            .insert(collection.clone());
    }

    fn implements(&self, contract: &LexRef, collection: &CollectionId) -> bool {
        self.0
            .get(contract)
            .is_some_and(|collections| collections.contains(collection))
    }

    /// The one collection implementing `contract`, when there is exactly one.
    fn sole(&self, contract: &LexRef) -> Option<&CollectionId> {
        let mut collections = self.0.get(contract)?.iter();
        match (collections.next(), collections.next()) {
            (Some(only), None) => Some(only),
            _ => None,
        }
    }
}

/// What resolution decided for one micro.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Resolution {
    pub bound: BTreeMap<String, BoundCollection>,
    /// Required bindings that resolved to nothing.
    pub unresolved: Vec<String>,
}

pub(crate) fn resolve(
    manifest: &MicroManifest,
    datum: Option<&BindingsDatum>,
    declared: &DeclaredCollections,
) -> Resolution {
    let mut resolution = Resolution::default();
    for request in &manifest.collection_requests {
        let configured = datum.and_then(|datum| datum.bindings.get(&request.binding));
        let target = match configured {
            // Configuration is final: an entry that names a collection the contract does not
            // allow, or whose grant no longer covers the request (it widened since), leaves
            // the binding unbound rather than falling back to the default or inheriting the
            // old consent.
            Some(Some(grant)) => (grant.covers(request)
                && declared.implements(&request.contract, &grant.collection))
            .then_some(&grant.collection),
            Some(None) => None,
            // A `Configured` request defaults; an `AtRuntime` one (or a resolution this build
            // does not know) is only ever bound by an explicit grant in the datum.
            None if request.resolution == BindingResolution::Configured => {
                declared.sole(&request.contract)
            }
            None => None,
        };
        // Access this build does not know cannot be granted.
        let bound = target.and_then(|id| match &request.access {
            Some(Access::Read) => Some(BoundCollection::read(id.clone())),
            Some(Access::Write) => Some(BoundCollection::write(id.clone())),
            Some(Access::Other(_)) | None => None,
        });
        match bound {
            Some(bound) => {
                resolution.bound.insert(request.binding.clone(), bound);
            }
            // Only a known `Optional` may stay unbound. An unknown necessity likely comes from
            // a newer manifest format, and blocking the start is the conservative reading.
            None if request.necessity != Necessity::Optional => {
                resolution.unresolved.push(request.binding.clone());
            }
            None => {}
        }
    }
    resolution
}

#[cfg(test)]
#[path = "bindings_tests.rs"]
mod tests;
