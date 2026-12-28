//! A drawer's own title and description.
//!
//! Both are [`TextDatum`]s on the drawer's descriptor document, which everyone in the drawer
//! already holds and only its owners may write. Its relays can read them too: a relay syncs the
//! descriptor to learn who may fetch what.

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
/// view polls the list of drawers, so a descriptor is opened again only once it has changed.
#[derive(Default)]
pub(super) struct Texts(Mutex<BTreeMap<DocId, (Rev, DrawerText)>>);

impl Texts {
    fn at(&self, descriptor: &DocId, rev: Rev) -> Option<DrawerText> {
        self.0
            .lock()
            .expect("never held across a panic")
            .get(descriptor)
            .filter(|(read_at, _)| *read_at == rev)
            .map(|(_, text)| text.clone())
    }

    fn put(&self, descriptor: DocId, rev: Rev, text: DrawerText) {
        self.0
            .lock()
            .expect("never held across a panic")
            .insert(descriptor, (rev, text));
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
        if let Some(text) = self.texts.at(descriptor, state.tree_rev) {
            return Ok(text);
        }
        let read = read_hydrated(self.hive(), descriptor, |doc| Ok(DrawerText::read(doc))).await?;
        // An unreadable descriptor can become readable with no change to the document, when its key
        // arrives, so only a text that was read is kept.
        let Some(text) = read else {
            return Ok(DrawerText::default());
        };
        // Something that just arrived is in the tree before the open document shows it. What was
        // read then can be older than the tree, and must not stand for it.
        if state.automerge_heads_rev == state.tree_rev {
            self.texts
                .put(descriptor.clone(), state.tree_rev, text.clone());
        }
        Ok(text)
    }

    /// Change what `drawer` calls itself: `None` leaves a text as it is, and an empty one removes
    /// it. Needs Admin over Owners, like every other write to the descriptor.
    pub async fn change_text(&self, drawer: DrawerId, change: DrawerText) -> Result<(), HostError> {
        let open = self.open_drawer(drawer).await?;
        open.administered(RoleKind::Owners).await?;
        if change == DrawerText::default() {
            return Ok(());
        }
        edit_hydrated(
            self.hive(),
            &open.reference().descriptor,
            open.acting().steward,
            move |tx| change.write(tx),
        )
        .await
    }
}
