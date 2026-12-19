//! Where the automerge heads of a document are listed, for a local consumer of
//! [`BigHive::automerge_heads_part_store`](crate::BigHive::automerge_heads_part_store).
//!
//! A document's automerge-heads object (the heads of its materialized copy, with the tree
//! revision they reflect) is a member of the [`part`] of every group part the document's object is
//! in, and of [`all_part`] whatever its parts. The consumer lists a part to learn which documents
//! moved, and reads [`key`]'s row to learn their heads. The parts are local: nobody is ever
//! granted them, so no peer is served or replays an automerge-heads object (executor law 6).

use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use keyhive_core::principal::document::id::DocumentId;

const KEY_PREFIX: &[u8] = b"frontier/";

/// The key of `doc`'s row in the automerge heads part store: the object whose payload is the
/// heads of the document's materialized copy and the tree revision they reflect, and which the
/// parts of [`part`] and [`all_part`] list. A function of the document alone: the same key in
/// every individual's view and on every node.
pub fn key(doc: DocumentId) -> ObjKey {
    ObjKey::new(&[KEY_PREFIX, &doc.to_bytes()].concat())
}

/// The document whose row `key` is (the inverse of [`key`]), or `None` for a key that is not
/// an automerge-heads row: a consumer that walks a part learns which documents moved without
/// knowing how the key is spelled.
pub fn doc(key: &ObjKey) -> Option<DocumentId> {
    let id: [u8; 32] = key.as_bytes().strip_prefix(KEY_PREFIX)?.try_into().ok()?;
    Some(DocumentId::from(
        keyhive_crypto::identifier::Identifier::from_bytes(id).ok()?,
    ))
}

/// The part that lists the automerge heads of the documents in the group part `group`.
pub fn part(group: &PartKey) -> PartKey {
    crate::executor::frontier_part(group)
}

/// The part that lists **every** automerge-heads object the scope admits, including those of
/// documents in no group part.
pub fn all_part() -> PartKey {
    crate::executor::frontier_all_part()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `doc` reads back what `key` wrote, and refuses what `key` never writes: another
    /// prefix, a short id, and 32 bytes that are not a verifying key.
    #[test]
    fn a_heads_key_names_its_document_and_nothing_else_names_one() {
        let id = keyhive_crypto::identifier::Identifier::from(
            &ed25519_dalek::SigningKey::from_bytes(&[7; 32]),
        );
        let doc_id = DocumentId::from(id);
        assert_eq!(doc(&key(doc_id)), Some(doc_id));
        assert_eq!(
            doc(&ObjKey::new(
                &[b"object/".as_slice(), &id.to_bytes()].concat()
            )),
            None
        );
        assert_eq!(doc(&ObjKey::new(b"frontier/doc")), None);
        let not_a_point = [KEY_PREFIX, &[0xff; 32]].concat();
        // 0xff..ff is past the field modulus: no canonical point encodes as it
        assert_eq!(doc(&ObjKey::new(&not_a_point)), None);
    }
}
