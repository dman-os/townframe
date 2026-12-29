//! A drawer's own title and description.
//!
//! Both are [`TextDatum`]s on the drawer's descriptor document, which everyone in the drawer
//! already holds and only its owners may write. Its relays can read them too: a relay syncs the
//! descriptor to learn who may fetch what. A title that must stay from relays goes to the
//! member-only root instead ([`KeylineDrawers::change_text`] with `sensitive`); members and
//! curators read it there, and a relay, which cannot read that doc, sees no title.

use std::collections::BTreeMap;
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

/// The texts read so far, by descriptor, each with the revision of the document it was read at.
///
/// Reading one opens the descriptor, which takes a lease and wakes whoever follows the document. A
/// view polls the list of drawers, so a descriptor is opened again only once it has changed. A
/// member-only title lives in a second document, so its revision is part of the reading too: a
/// change there must invalidate the cache even when the descriptor has not moved.
#[derive(Default)]
pub(super) struct Texts(Mutex<BTreeMap<DocId, Reading>>);

struct Reading {
    rev: Rev,
    /// The drawer's member-only doc, if it has one, and its revision, if it was here.
    sensitive: Option<(DocId, Option<Rev>)>,
    text: DrawerText,
}

impl Texts {
    /// The member-only doc a cached reading used, if the descriptor is still at `rev`. `None` when
    /// the descriptor has moved, so the reading must be made again before its revision is known.
    fn sensitive_at(&self, descriptor: &DocId, rev: Rev) -> Option<Option<DocId>> {
        self.0
            .lock()
            .expect("never held across a panic")
            .get(descriptor)
            .filter(|reading| reading.rev == rev)
            .map(|reading| reading.sensitive.as_ref().map(|(doc, _)| doc.clone()))
    }

    fn at(&self, descriptor: &DocId, rev: Rev, sensitive_rev: Option<Rev>) -> Option<DrawerText> {
        self.0
            .lock()
            .expect("never held across a panic")
            .get(descriptor)
            .filter(|reading| {
                reading.rev == rev
                    && reading.sensitive.as_ref().and_then(|(_, at)| *at) == sensitive_rev
            })
            .map(|reading| reading.text.clone())
    }

    fn put(
        &self,
        descriptor: DocId,
        rev: Rev,
        sensitive: Option<(DocId, Option<Rev>)>,
        text: DrawerText,
    ) {
        self.0.lock().expect("never held across a panic").insert(
            descriptor,
            Reading {
                rev,
                sensitive,
                text,
            },
        );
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
    /// What `drawer` calls itself, as far as this node can read, which is nothing without a realm
    /// in it.
    pub async fn drawer_text(&self, drawer: DrawerId) -> Result<DrawerText, HostError> {
        let Some(entry) = self.realms().realm_entry(drawer).await? else {
            return Ok(DrawerText::default());
        };
        let descriptor = &entry.descriptor;
        let document = crate::hive::document_id(descriptor)
            .map_err(|_| HostError::NotADoc(descriptor.clone()))?;
        // Taken before the read, so a change that lands in between is read again next time.
        let Some(state) = self.hive().doc_head_state(&document).await else {
            return Ok(DrawerText::default());
        };
        // The member-only doc the last reading preferred from, if the descriptor has not moved. Its
        // revision is checked cheaply, so an unchanged reading costs no document open.
        let sensitive_rev = match self
            .texts
            .sensitive_at(descriptor, state.tree_rev)
            .flatten()
        {
            Some(doc) => {
                let id =
                    crate::hive::document_id(&doc).map_err(|_| HostError::NotADoc(doc.clone()))?;
                self.hive()
                    .doc_head_state(&id)
                    .await
                    .map(|state| state.tree_rev)
            }
            None => None,
        };
        if let Some(text) = self.texts.at(descriptor, state.tree_rev, sensitive_rev) {
            return Ok(text);
        }
        let read = read_hydrated(self.hive(), descriptor, |doc| {
            let sensitive =
                descriptor_doc::read(doc)?.and_then(|descriptor| descriptor.sensitive_meta);
            Ok((DrawerText::read(doc), sensitive))
        })
        .await?;
        // An unreadable descriptor can become readable with no change to the document, when its key
        // arrives, so only a text that was read is kept.
        let Some((public, sensitive)) = read else {
            return Ok(DrawerText::default());
        };
        let mut text = public;
        let mut sensitive_reading = None;
        // Something that just arrived is in the tree before the open document shows it. What was
        // read then can be older than the tree, and must not stand for it.
        let mut settled = state.automerge_heads_rev == state.tree_rev;
        if let Some(sensitive) = sensitive {
            let id = crate::hive::document_id(&sensitive)
                .map_err(|_| HostError::NotADoc(sensitive.clone()))?;
            let held = self.hive().doc_head_state(&id).await;
            sensitive_reading = Some((sensitive.clone(), held.as_ref().map(|held| held.tree_rev)));
            // While it has not arrived there is nothing to prefer, and its arrival is a new
            // revision, which makes this reading stale.
            if let Some(held) = held {
                let read = |doc: &_| Ok(DrawerText::read(doc));
                match read_hydrated(self.hive(), &sensitive, read).await? {
                    // Prefer the member-only texts where this node can read them. A relay cannot
                    // read this doc, so it keeps the public texts, which hold no member-only title.
                    Some(private) => {
                        text.title = private.title.or(text.title);
                        text.description = private.description.or(text.description);
                        settled &= held.automerge_heads_rev == held.tree_rev;
                    }
                    // Unreadable now; its key may arrive later, so do not cache this reading.
                    None => settled = false,
                }
            }
        }
        if settled {
            self.texts.put(
                descriptor.clone(),
                state.tree_rev,
                sensitive_reading,
                text.clone(),
            );
        }
        Ok(text)
    }

    /// Change what `drawer` calls itself: `None` leaves a text as it is, and an empty one removes
    /// it. Needs Admin over Owners, like every other write to the descriptor. With `sensitive`, the
    /// texts go to the member-only root instead, which relays and anchors cannot read.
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
        // The member-only root is a different document from the descriptor. A drawer founded before
        // that root existed has none, and a private title must not fall back to the public one.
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
