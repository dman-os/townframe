//! The placement grammar shared by document scopes, realm selection and Keyline.

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::views::EntryKind;

/// Both forms name the Drawer node, written like a document id.
pub(crate) fn parse_placement(placement: &str) -> Option<(EntryKind, DocId)> {
    let (mode, id) = placement.split_once(' ')?;
    let kind = match mode {
        "drawer" => EntryKind::Shared,
        "owned" => EntryKind::Owned,
        _ => return None,
    };
    Some((kind, id.parse().ok()?))
}

pub(crate) fn owned_drawer(placement: &str) -> Option<DocId> {
    match parse_placement(placement)? {
        (EntryKind::Owned, drawer) => Some(drawer),
        (EntryKind::Shared, _) => None,
    }
}
