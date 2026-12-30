//! A drawer's own title and description.
//!
//! Both are [`TextDatum`]s on the drawer's descriptor document, which everyone in the drawer
//! already holds and only its owners may write. Its relays can read them too: a relay syncs the
//! descriptor to learn who may fetch what. A title that must stay from relays goes to the
//! member-only root instead ([`KeylineDrawers::change_text`] with `sensitive`); members and
//! curators read it there, and a relay, which cannot read that doc, sees no title.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

use automerge::ReadDoc;
use automerge::transaction::Transactable;
use automerge::transaction::Transaction;
use big_automata_rpc_core::Rev;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::text::DESCRIPTION;
use big_cabinet_core::text::TITLE;
use big_cabinet_core::text::TextDatum;
use keyhive_core::principal::individual::id::IndividualId;
use keyline::power::Power;

use super::descriptor_doc;
use super::host::HostError;
use super::host::KeylineDrawers;
use super::invites::doc_ops::edit_hydrated;
use super::invites::doc_ops::read_datum;
use super::invites::doc_ops::read_hydrated;
use super::invites::doc_ops::write_datum;

/// How a drawer, or another document, names itself. A field is `None` when the owners set none, and when it can't be read
/// here: a drawer is still listed when its title is missing or malformed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DrawerText {
    pub title: Option<String>,
    pub description: Option<String>,
}

/// Cache the two documents separately, never the result of applying a realm's standing.
/// Opening a descriptor takes a lease and wakes its followers; neither a change of standing
/// nor a member-only edit requires opening an unchanged descriptor again.
#[derive(Default)]
pub(super) struct Texts(Mutex<BTreeMap<DocId, Arc<Reading>>>);

struct Reading {
    steward: IndividualId,
    revision: Revision,
    public: DrawerText,
    sensitive: Option<DocId>,
    // Scoped to this descriptor revision, so a new pointer never inherits the old text.
    private: Mutex<Option<(Revision, DrawerText)>>,
}

// Membership can change the materialized history at the same tree counter.
type Revision = (Rev, big_hive::document::Epoch);

impl Texts {
    fn at(
        &self,
        descriptor: &DocId,
        steward: IndividualId,
        revision: Revision,
    ) -> Option<Arc<Reading>> {
        self.0
            .lock()
            .expect("never held across a panic")
            .get(descriptor)
            .filter(|reading| reading.steward == steward && reading.revision == revision)
            .cloned()
    }

    pub(super) fn forget(&self, descriptor: &DocId) {
        self.0
            .lock()
            .expect("never held across a panic")
            .remove(descriptor);
    }
}

/// Make `slot` read `value`, or remove it if `value` is empty.
fn write_text(tx: &mut Transaction<'_>, slot: &str, value: String) -> Result<(), String> {
    let held = read_datum::<TextDatum>(tx, slot);
    // A text that doesn't decode has no media type to keep, and storing over it could be refused
    // for its shape, so it goes first.
    if (value.is_empty() || held.is_err())
        && let Some((_, datums)) = tx
            .get(automerge::ROOT, "datums")
            .map_err(|error| error.to_string())?
    {
        let key = DatumKey::from_text(TextDatum::ID, slot)
            .expect("a text slot is well formed")
            .to_string();
        if tx
            .get(&datums, key.as_str())
            .map_err(|error| error.to_string())?
            .is_some()
        {
            tx.delete(&datums, key.as_str())
                .map_err(|error| error.to_string())?;
        }
    }
    if value.is_empty() {
        return Ok(());
    }
    let text = match held {
        Ok(Some(held)) => TextDatum { value, ..held },
        Ok(None) | Err(_) => TextDatum::plain(value),
    };
    write_datum(tx, slot, &text)
}

impl DrawerText {
    /// The texts that name `doc` itself. A malformed one is somebody's bad write and reads as none.
    pub(super) fn read(doc: &impl ReadDoc) -> Self {
        let text = |slot| match read_datum::<TextDatum>(doc, slot) {
            Ok(text) => text.map(|text| text.value).filter(|text| !text.is_empty()),
            Err(error) => {
                tracing::warn!(slot, error, "ignoring a malformed title or description");
                None
            }
        };
        Self {
            title: text(TITLE),
            description: text(DESCRIPTION),
        }
    }

    /// Change the texts of the document `tx` edits: `None` leaves one as it is, and an empty one
    /// removes it.
    pub(super) fn write(self, tx: &mut Transaction<'_>) -> Result<(), String> {
        for (slot, value) in [(TITLE, self.title), (DESCRIPTION, self.description)] {
            if let Some(value) = value {
                write_text(tx, slot, value)?;
            }
        }
        Ok(())
    }
}

impl KeylineDrawers {
    /// What `drawer` calls itself, as far as this node's realm in it can read.
    pub async fn drawer_text(&self, drawer: DrawerId) -> Result<DrawerText, HostError> {
        let Some(entry) = self.realms().realm_entry(drawer).await? else {
            return Ok(DrawerText::default());
        };
        let descriptor = &entry.descriptor;
        let document = crate::hive::document_id(descriptor)
            .map_err(|_| HostError::NotADoc(descriptor.clone()))?;
        // The hive can open a document on another individual's standing. Check this
        // realm even on cache hits: grants can change without either document moving.
        let hive = self.hive();
        let steward = entry.realm.steward;
        let reader = [steward.into()];
        let version = hive.certificate_version().await;
        if hive.standing(document.into(), &reader).await[0] < Some(Power::Read) {
            return Ok(DrawerText::default());
        }
        // Taken before the read, so a change that lands in between is read again next time.
        let Some(state) = hive.doc_head_state(&document).await else {
            return Ok(DrawerText::default());
        };
        let revision = (state.tree_rev, state.automerge_heads_epoch);
        let reading = if let Some(hit) = self.texts.at(descriptor, steward, revision) {
            hit
        } else {
            let locator = descriptor.clone();
            let read = read_hydrated(hive, descriptor, move |doc| {
                let Some(directory) =
                    descriptor_doc::read(doc)?.filter(|d| d.drawer_id() == drawer)
                else {
                    return Ok((DrawerText::default(), None));
                };
                let sensitive = descriptor_doc::founding(doc)?
                    .member_metadata(&directory, &locator)
                    .cloned();
                Ok((DrawerText::read(doc), sensitive))
            })
            .await?;
            let Some((public, sensitive)) = read else {
                return Ok(DrawerText::default());
            };
            let reading = Arc::new(Reading {
                steward,
                revision,
                public,
                sensitive,
                private: Mutex::default(),
            });
            // Arrival in the tree can precede materialization. Never cache an older
            // reading as the new revision, or an unreadable document as empty text.
            if state.automerge_heads_rev == state.tree_rev {
                self.texts
                    .0
                    .lock()
                    .expect("never held across a panic")
                    .insert(descriptor.clone(), Arc::clone(&reading));
            }
            reading
        };
        let mut text = DrawerText::default();
        if let Some(sensitive) = &reading.sensitive {
            let id = crate::hive::document_id(sensitive)
                .map_err(|_| HostError::NotADoc(sensitive.clone()))?;
            if hive.standing(id.into(), &reader).await[0] >= Some(Power::Read)
                && let Some(held) = hive.doc_head_state(&id).await
            {
                let revision = (held.tree_rev, held.automerge_heads_epoch);
                let mut private = reading
                    .private
                    .lock()
                    .expect("never held across a panic")
                    .as_ref()
                    .filter(|(rev, _)| *rev == revision)
                    .map(|(_, private)| private.clone());
                if private.is_none() {
                    private =
                        read_hydrated(hive, sensitive, |doc| Ok(DrawerText::read(doc))).await?;
                    if let Some(private) = &private
                        && held.automerge_heads_rev == held.tree_rev
                    {
                        *reading.private.lock().expect("never held across a panic") =
                            Some((revision, private.clone()));
                    }
                }
                if let Some(private) = private {
                    text = private;
                }
            }
        }
        // Don't combine permissions from different snapshots or return a reading
        // whose grant may have been revoked while either document was opening.
        if hive.certificate_version().await != version {
            return Ok(DrawerText::default());
        }
        text.title = text.title.or_else(|| reading.public.title.clone());
        text.description = text
            .description
            .or_else(|| reading.public.description.clone());
        Ok(text)
    }

    /// Change what `drawer` calls itself: `None` leaves a text as it is, and an empty one removes
    /// it. Needs Admin over Owners. With `sensitive`, the texts go to the member-only metadata doc
    /// instead, which relays and anchors cannot read (and which Curators+ hold Edit over at the
    /// Keyline layer).
    pub async fn change_text(
        &self,
        drawer: DrawerId,
        change: DrawerText,
        sensitive: bool,
    ) -> Result<(), HostError> {
        let open = self.open_drawer(drawer).await?;
        open.administered(RoleKind::Owners).await?;
        if change == DrawerText::default() {
            return Ok(());
        }
        // Never substitute public storage for an unverified member-only root.
        let target = if sensitive {
            open.sensitive_meta_doc()
                .cloned()
                .ok_or(HostError::NoSensitiveRoot(drawer))?
        } else {
            open.reference().descriptor.clone()
        };
        edit_hydrated(self.hive(), &target, open.acting().steward, move |tx| {
            change.write(tx)
        })
        .await
    }
}
