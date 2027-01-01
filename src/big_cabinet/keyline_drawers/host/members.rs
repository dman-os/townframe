//! Changing who is in a drawer and as what, as commands that a caller may repeat.

use big_cabinet_core::drawer::MemberId;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::AssignableRole;
use big_hive::coordinator::PlanError;
use big_hive::document::Rejected;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::SqlError;

use super::HostError;
use super::KeylineDrawers;
use super::entries::Command;
use crate::doc::commands::Detail;
use crate::keyline_drawers::members::DrawerError;

/// Give `member` the role `to`, or take them out of the drawer without one. A plan prepared from what
/// somebody else has changed since is refused, and prepared again.
pub(in crate::keyline_drawers) async fn change_member(
    drawers: &KeylineDrawers,
    command: Command,
    drawer: DrawerId,
    member: MemberId,
    to: Option<AssignableRole>,
) -> Result<(), HostError> {
    if command.receipt(drawers).await?.is_some() {
        return Ok(());
    }
    let MemberId(key) = member;
    let who = Identifier::from_bytes(key.0).map_err(|_| DrawerError::NotAMember(member))?;
    let detail = match to {
        Some(_) => Detail::SetRole,
        None => Detail::RemoveMember,
    };
    let done = command.record(drawer.doc(), detail);
    loop {
        let read = drawers.hive.certificate_version().await;
        let mut open = drawers.open_drawer(drawer).await?;
        let changed = match to {
            Some(role) => open.set_role(who, role, Some(&done)).await,
            None => open.remove(who, Some(&done)).await,
        };
        match changed {
            Ok(()) => {
                // Moving a manager replaces the drawer's roles, which who may change what is read by.
                // Read the descriptor again: a concurrent command may have taken this id and rewritten
                // it, and the handle here would then name the old generation.
                let open = drawers.open_drawer(drawer).await?;
                drawers.track(&open).await?;
                break;
            }
            Err(DrawerError::Plan(PlanError::Refused {
                why: Rejected::HeadsMoved { .. },
                ..
            })) => {}
            Err(DrawerError::Plan(PlanError::Membership { .. }))
                if drawers.hive.certificate_version().await != read => {}
            Err(error) => return Err(error.into()),
        }
    }
    // Either there was nothing to change, or somebody else took the id meanwhile.
    if command.receipt(drawers).await?.is_none() {
        match drawers.commands.record(&done).await {
            Ok(()) => {}
            Err(SqlError::NoRows) => {
                command.receipt(drawers).await?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}
