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

/// The part that lists the automerge heads of the documents in the group part `group`.
pub fn part(group: &PartKey) -> PartKey {
    crate::executor::frontier_part(group)
}

/// The part that lists **every** automerge-heads object the scope admits, including those of
/// documents in no group part.
pub fn all_part() -> PartKey {
    crate::executor::frontier_all_part()
}
