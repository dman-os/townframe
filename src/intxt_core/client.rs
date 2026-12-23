//! Read intxt content and private capture through narrowly scoped Cabinet handles.

mod recent;
mod record;
mod session;

pub use recent::Activity;
pub use record::Recorder;
pub use session::SessionHeader;
pub use session::TurnRecord;

use crate::generic::Body;
use crate::generic::Intxt;
use crate::generic::Title;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumEvent;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumsRead;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::ObservedDatum;
use big_cabinet_core::doc::PollDatums;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::ListedDoc;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::query::DatumSelection;
use big_cabinet_core::query::Predicate;
use serde::de::DeserializeOwned;
use service_client_core_rs::Client;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::Xrpc;
use service_core_rs::ClientError;
use service_core_rs::RequestContext;
use std::collections::BTreeSet;

#[derive(Debug, PartialEq)]
pub struct Index {
    pub title: Title,
    pub body: Body,
}

#[derive(Debug, thiserror::Error)]
pub enum IntxtError {
    #[error("drawer membership has ended")]
    Lapsed,
    #[error("the index is missing an accepted record")]
    Incomplete,
    #[error("more than one owned intxt index")]
    Ambiguous,
    #[error("invalid index record: {0}")]
    Invalid(String),
    #[error("capture inventory: {0}")]
    Capture(String),
    #[error("Cabinet: {0}")]
    Cabinet(#[from] ClientError<DocsError>),
}

fn key<T: DatumMember>() -> DatumKey {
    DatumKey::from_text(T::ID, "main").unwrap()
}

impl Index {
    pub(crate) fn decode(mut read: DatumsRead) -> Result<Self, IntxtError> {
        fn take<T: DatumMember + DeserializeOwned>(read: &mut DatumsRead) -> Result<T, IntxtError> {
            let Some(DatumRead::Accepted { value, .. }) = read.datums.remove(&key::<T>()) else {
                return Err(IntxtError::Incomplete);
            };
            serde_json::from_value(value).map_err(|error| IntxtError::Invalid(error.to_string()))
        }
        take::<Intxt>(&mut read)?;
        Ok(Self {
            title: take(&mut read)?,
            body: take(&mut read)?,
        })
    }
}

/// Only marker events are requested. A later page can still remove an earlier candidate.
#[derive(Default)]
pub(crate) struct Candidates(BTreeSet<DocId>);

impl Candidates {
    pub(crate) fn apply(&mut self, events: impl IntoIterator<Item = DatumEvent>) {
        for event in events {
            match event {
                DatumEvent::Datum {
                    doc_id,
                    datum: ObservedDatum::Present { .. },
                    ..
                } => {
                    self.0.insert(doc_id);
                }
                DatumEvent::Datum {
                    doc_id,
                    datum: ObservedDatum::Removed { .. },
                    ..
                }
                | DatumEvent::Leave { doc_id, .. } => {
                    self.0.remove(&doc_id);
                }
            }
        }
    }

    pub(crate) fn select(&self, docs: &[ListedDoc]) -> Result<Option<DocId>, IntxtError> {
        let mut owned = docs.iter().filter(|row| {
            row.kind == EntryKind::Owned
                && row.state == EntryState::Listed
                && self.0.contains(&row.doc)
        });
        let first = owned.next();
        if owned.next().is_some() {
            return Err(IntxtError::Ambiguous);
        }
        Ok(first.map(|row| row.doc.clone()))
    }
}

/// Uses an existing Docs handle, never a grant to administer or enumerate other drawers.
pub struct Caller<H> {
    client: Client<Xrpc<H>>,
    capability: CapId,
}

impl<H: HttpTransport> Caller<H> {
    pub fn new(transport: H, capability: CapId) -> Self {
        Self {
            client: Client::new(Xrpc(transport)),
            capability,
        }
    }

    /// `None` means no marker was observed on a currently listed, owned document.
    /// A caller that already knows this drawer is an intxt should treat that as unresolved.
    pub async fn open(&self, root: &DrawerView) -> Result<Option<(DocId, Index)>, IntxtError> {
        if matches!(root.standing, Standing::Lapsed { .. }) {
            return Err(IntxtError::Lapsed);
        }
        let mut candidates = Candidates::default();
        let mut after = 0;
        loop {
            let page = self
                .client
                .call(
                    RequestContext::root(),
                    PollDatums {
                        capability: self.capability,
                        predicate: Predicate::InDrawer {
                            // Docs encodes a drawer constraint as its node key in a DocId
                            // slot. The descriptor is a different document, not the scope.
                            drawer_id: DocId::new(root.drawer.drawer.node().0),
                            transitive: false,
                            at_least: DrawerAccess::Read,
                        },
                        datums: DatumSelection::Of {
                            tags: BTreeSet::new(),
                            keys: [key::<Intxt>()].into(),
                        },
                        after,
                        limit: 0,
                        hold_ms: 0,
                    },
                )
                .await?;
            candidates.apply(page.events);
            if page.caught_up {
                break;
            }
            assert!(page.through > after, "a nonterminal poll must advance");
            after = page.through;
        }
        let Some(doc_id) = candidates.select(&root.docs)? else {
            return Ok(None);
        };
        // Recheck the marker in the same snapshot as the title and order. The frontier
        // reports membership, not whether the current values have passed admission.
        let read = self
            .client
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability: self.capability,
                    doc_id: doc_id.clone(),
                    at: At::Current,
                    datums: Some([key::<Intxt>(), key::<Title>(), key::<Body>()].into()),
                    optimistic: false,
                },
            )
            .await?;
        Ok(Some((doc_id, Index::decode(read)?)))
    }
}
