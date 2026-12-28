//! Derive connectivity from local replicas, never addresses saved with custody.
use big_cabinet_core::DocId;

use super::*;
use crate::keyline_drawers::realm::UnboundRealm;

async fn routes(drawers: &KeylineDrawers, doc: &DocId) -> Result<Option<Routes>, HostError> {
    let resolved = read_hydrated(drawers.hive(), doc, |snapshot| {
        Ok(read_datum::<Invite>(snapshot, "main")
            .and_then(|invite| invite.map(|i| Routes::read(snapshot, &i)).transpose()))
    })
    .await?;
    match resolved {
        None => Ok(None),
        Some(Ok(routes)) => Ok(routes),
        Some(Err(error)) => {
            tracing::warn!(%doc, %error,"invalid invitation destinations");
            Ok(None)
        }
    }
}

pub(super) async fn pending(
    drawers: &KeylineDrawers,
    attempt: &UnboundRealm,
    submit: bool,
) -> Result<Vec<Demand>, HostError> {
    let mut demands = Vec::new();
    if attempt.expires_at.is_some_and(|t| t <= Timestamp::now()) {
        return Ok(demands);
    }
    // mint_unbound reserves custody before the bid exists, and can be
    // interrupted. A reserved id is not a bid that can be submitted.
    let bid = crate::hive::document_id(&attempt.bid_doc)
        .expect("stored attempt identifies a bid document");
    if drawers
        .hive()
        .doc_head_state(&bid)
        .await
        .is_none_or(|head| head.tree_rev == 0)
    {
        return Ok(demands);
    }
    let Some(routes) = routes(drawers, &attempt.invite_doc).await? else {
        return Ok(demands);
    };
    if submit && routes.hosts.is_empty() {
        demands.push(Demand {
            id: format!("invite-submit:{}", attempt.group),
            local: GroupKey(attempt.bid_device.to_bytes()),
            contact: routes.usher,
            expires_at: attempt.expires_at,
            discover_devices: false,
        });
    }
    for (index, contact) in routes.collect.into_iter().enumerate() {
        demands.push(Demand {
            id: format!("invite-collect:{}:{index}", attempt.group),
            local: GroupKey(attempt.device.to_bytes()),
            contact,
            expires_at: attempt.expires_at,
            discover_devices: false,
        });
    }
    Ok(demands)
}

async fn delivery(
    drawers: &KeylineDrawers,
    open: &OpenDrawer,
    admission: InviteAdmission,
    record: &InviteRecord,
) -> Result<Option<Demand>, HostError> {
    let drawer = open.acting().drawer;
    let Ok(group) = Identifier::from_bytes(admission.offered_group.0) else {
        return Ok(None);
    };
    let target = Identifier::from_bytes(drawer.node().0).unwrap();
    if drawers
        .hive()
        .agent_access_on(group, target)
        .await
        .is_none()
    {
        return Ok(None);
    }
    // Re-read addresses, but never follow a device substitution after approval.
    let Some(Some((contact, expires))) =
        read_hydrated(drawers.hive(), &admission.bid_doc, move |doc| {
            let Some(bid) = read_datum::<InviteBid>(doc, "main").ok().flatten() else {
                return Ok(None);
            };
            let Ok(node) = document::resolve::<NodeAddress>(doc, &bid.node) else {
                return Ok(None);
            };
            if bid.offered_group != admission.offered_group
                || node.contact_card != admission.device_card
                || node.addresses.is_empty()
            {
                return Ok(None);
            }
            Ok(document::contact(&node).ok().map(|c| (c, bid.expires_at)))
        })
        .await?
    else {
        return Ok(None);
    };
    Ok(Some(Demand {
        id: format!(
            "invite-deliver:{}:{}:{}",
            drawer,
            DrawerId::new(admission.invite_drawer),
            DrawerId::new(admission.invite_realm)
        ),
        local: GroupKey(open.acting().device.to_bytes()),
        contact,
        expires_at: record.expires_at.into_iter().chain(expires).min(),
        discover_devices: false,
    }))
}

pub(in crate::keyline_drawers) async fn invite_demands(
    drawers: &KeylineDrawers,
) -> Result<Vec<Demand>, HostError> {
    let mut demands = Vec::new();
    for attempt in drawers.realms().unbound_realms().await? {
        demands.extend(pending(drawers, &attempt, true).await?);
    }
    for reference in drawers.held_drawers().await? {
        let open = match drawers.get(reference).await {
            Ok(open) => open,
            Err(
                HostError::NoRealm(_)
                | HostError::Drawer(DrawerError::Absent | DrawerError::Unreadable),
            ) => continue,
            Err(e) => return Err(e),
        };
        match open.require_manager().await {
            Ok(_) => {}
            Err(DrawerError::Denied { .. }) => continue,
            Err(e) => return Err(e.into()),
        }
        let Some((records, admissions)) =
            read_hydrated(drawers.hive(), open.manager_meta_doc(), |doc| {
                Ok((
                    read_all_datums::<InviteRecord>(doc)?,
                    read_all_datums::<InviteAdmission>(doc)?,
                ))
            })
            .await?
        else {
            continue;
        };
        let now = Timestamp::now();
        for (_, record) in &records {
            if record.status.known() != Some(KnownInviteRecordStatus::Open)
                || record.expires_at.is_some_and(|until| until <= now)
            {
                continue;
            }
            // ManagerMeta carries custody but no addresses. A co-hosted invite
            // can be fetched as the isolated owner via the target's verified
            // nodeAddress, authenticating the invite device, not the target one.
            if record.created_by != open.acting().group
                && let Some(bootstrap) = &record.bootstrap
                && let Some(contact) = drawers.collection.resolve(open.acting().drawer, bootstrap)
            {
                let owner = usher::decode_bundle(&record.owner_device_bundle)?.individual_id();
                demands.push(Demand {
                    id: format!("invite-owner:{}", DrawerId::new(record.invite_drawer)),
                    local: GroupKey(owner.to_bytes()),
                    contact,
                    expires_at: record.expires_at,
                    discover_devices: false,
                });
            }
            let Some(routes) = routes(drawers, &record.invite_doc).await? else {
                continue;
            };
            if record.created_by == open.acting().group {
                let selected = drawers.collection.nodes(open.acting().drawer);
                if !selected.is_empty()
                    && !selected.iter().cloned().eq(routes
                        .collect
                        .iter()
                        .map(|c| document::node(&c.card, &c.addresses)))
                {
                    document::refresh_collection(drawers, record, selected).await?;
                }
            }
            if routes.hosts.is_empty() {
                continue;
            }
            let usher = usher::decode_bundle(&record.usher_bundle)?.contact_card();
            if routes.usher.card != usher.to_bytes() {
                continue;
            }
            for (index, contact) in routes.hosts.into_iter().enumerate() {
                demands.push(Demand {
                    id: format!(
                        "invite-review:{}:{index}",
                        DrawerId::new(record.invite_drawer)
                    ),
                    local: GroupKey(usher.id().to_bytes()),
                    contact,
                    expires_at: record.expires_at,
                    discover_devices: true,
                });
            }
        }
        for (_, admission) in admissions {
            if admission.status.known() != Some(KnownInviteAdmissionStatus::Admitted) {
                continue;
            }
            if let Some((_, record)) = records
                .iter()
                .find(|(_, r)| r.invite_drawer == admission.invite_drawer)
                && record.status.known() != Some(KnownInviteRecordStatus::Expired)
                && record.expires_at.is_none_or(|t| t > now)
                && let Some(demand) = delivery(drawers, &open, admission, record).await?
            {
                demands.push(demand);
            }
        }
    }
    Ok(demands)
}
