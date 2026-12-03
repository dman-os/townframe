//! What the machine hands encryption for one write: the change and, for a boundary change, the
//! fragment it heads (see the [module docs](super) on fragments).

use automerge::ChangeHash;

/// A change the machine made on the live document, and the fragment it heads if its hash is of
/// a boundary depth. The two are encrypted together and committed in one transaction (see the
/// module docs on fragments).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Draft {
    /// The change, in chunk form.
    pub bytes: Vec<u8>,
    pub fragment: Option<Bundle>,
}

/// The fragment a boundary change heads, as the live document yields it: the automerge bundle
/// of the changes the fragment covers (`get_fragment`, `bundle`) and the shape the tree's
/// fragment record needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bundle {
    /// The changes just outside the fragment, which it depends on.
    pub boundary: Vec<ChangeHash>,
    /// The fragment's members of a boundary depth themselves, except its head.
    pub checkpoints: Vec<ChangeHash>,
    /// `Automerge::bundle` of the members.
    pub bytes: Vec<u8>,
}
