//! What a routine's creation of a drawer leaves behind (ADR 049 section 6.1, ADR 073).

use super::*;

impl State {
    /// A routine of `cartridge_id` created `drawer` through its own call. No standing is recorded
    /// anywhere (the acting individual owns what it creates, and local actors act on handles); what
    /// the cartridge gets is a grant datum for the drawer at Admin, the level of an owner. It is written through the same config edit as
    /// `set_grant`, not by the guest, so the grant shows in the person's per-cartridge consent and
    /// audit view like any other, and the reconcile the edit runs adds the drawer to the cartridge's
    /// handle scopes and re-mints its handles.
    pub(super) async fn drawer_created(
        &mut self,
        context: &RequestContext,
        cartridge_id: &CartridgeId,
        drawer: DrawerId,
    ) -> Res<()> {
        self.edit_cartridge_config(context, cartridge_id, move |config| {
            config.set_grant(
                GrantKey::Drawer(drawer),
                Some(GrantBody::access(DrawerAccess::Admin.into())),
            )
        })
        .await
    }
}
