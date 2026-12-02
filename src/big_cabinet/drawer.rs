//! The key shape of a `drawer <id>` placement, which the docs service still reads off a create
//! request. ADR 073's drawers live in [`crate::keyline_drawers`].

use big_cabinet_core::drawer::protocol::DrawerId;

/// The drawer a `drawer <id>` placement names.
pub(crate) fn parse_placement(placement: &str) -> Option<DrawerId> {
    placement.strip_prefix("drawer ")?.parse().ok()
}
