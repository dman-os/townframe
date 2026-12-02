//! What the docs service and the datum-set index still read of the old drawer layer (a drawer doc's
//! roster in datums, `drawer <id>` placements): the roster tables and the key shapes. The service
//! that wrote them (on `big_repo`) is gone; ADR 073's drawers live in [`crate::keyline_drawers`].

use big_cabinet_core::DatumKey;
use big_cabinet_core::dmeta::DocId;
use big_cabinet_core::drawer::protocol::DrawerId;

pub(crate) mod sqlite {
    include!("drawer/sqlite/gen.rs");
}

/// The target of an entry key: `docEntry/<id>` or `childEntry/<id>` names it in the key slot.
pub(crate) fn entry_target(key: &DatumKey) -> Option<DocId> {
    std::str::from_utf8(key.slot_bytes()).ok()?.parse().ok()
}

/// The drawer a `drawer <id>` placement names.
pub(crate) fn parse_placement(placement: &str) -> Option<DrawerId> {
    placement.strip_prefix("drawer ")?.parse().ok()
}
