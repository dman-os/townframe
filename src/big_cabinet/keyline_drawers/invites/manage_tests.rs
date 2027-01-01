use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use keyline::power::Power;

use super::*;
use crate::keyline_drawers::descriptor_doc;
use crate::keyline_drawers::found::NewDrawer;
use crate::keyline_drawers::found::Reserved;
use crate::keyline_drawers::found::found_drawer;
use crate::keyline_drawers::test_hive::people;

async fn admission(
    hive: &crate::hive::Hive,
    drawer: DrawerId,
    shared: GroupKey,
    manager: Realm,
    bid: Realm,
) -> InviteAdmission {
    let member_doc = hive
        .create_doc(
            bid.steward,
            big_hive::NewDoc {
                roots: Some(vec![
                    (
                        big_hive::Principal::Id(Identifier::from_bytes(bid.group.0).unwrap()),
                        Power::Edit,
                    ),
                    (
                        big_hive::Principal::Id(Identifier::from_bytes(shared.0).unwrap()),
                        Power::Read,
                    ),
                ]),
                content: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    InviteAdmission {
        invite_drawer: drawer,
        invite_realm: DrawerId::new(bid.group.0),
        bid_doc: drawer.doc(),
        offered_group: bid.group,
        profile_doc: Some(crate::hive::doc_id(member_doc)),
        device_card: String::new(),
        proof: Vec::new(),
        display_name: Some("Alice".into()),
        status: InviteAdmissionStatus::Admitted,
        decided_by: Some(manager.group),
        decided_at: None,
        extra: Default::default(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stale_admission_does_not_grant_membership_or_write_a_decision() {
    let (hive, persons) = people(4).await;
    let reserved = Reserved::new(&hive);
    let owner = persons[0].founder(&reserved);
    let founded = found_drawer(
        &hive,
        reserved,
        &owner,
        NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        },
        descriptor_doc::stage,
    )
    .await
    .unwrap();
    let open = OpenDrawer::open(&hive, owner).await.unwrap();
    let manager = persons[1].invitee(&hive, owner.drawer).await;
    open.admit(
        Identifier::from_bytes(manager.group.0).unwrap(),
        KnownInviteGrantRole::MemberManager,
    )
    .await
    .unwrap();
    let mut as_manager = OpenDrawer::open(&hive, manager).await.unwrap();
    let shared = open.role_node(RoleKind::Shared).unwrap();
    let first = admission(
        &hive,
        founded.drawer,
        shared,
        manager,
        persons[2].invitee(&hive, owner.drawer).await,
    )
    .await;
    let second = admission(
        &hive,
        founded.drawer,
        shared,
        manager,
        persons[3].invitee(&hive, owner.drawer).await,
    )
    .await;
    let first_group = Identifier::from_bytes(first.offered_group.0).unwrap();
    let second_group = Identifier::from_bytes(second.offered_group.0).unwrap();

    // Both contenders expect the same ManagerMeta snapshot. The first decision advances its
    // heads before the second tries to apply its plan.
    let heads = read_hydrated(&hive, open.manager_meta_doc(), |doc| Ok(doc.get_heads()))
        .await
        .unwrap()
        .unwrap();
    let members = Identifier::from_bytes(open.role_node(RoleKind::Members).unwrap().0).unwrap();
    let role = KnownInviteGrantRole::MemberRead;
    // An expiry discovered at commit rolls back the public entry and the membership certificate.
    assert!(matches!(
        commit_admission(
            &as_manager,
            role,
            heads.clone(),
            Some(Timestamp::now()),
            second.clone(),
        )
        .await,
        Err(HostError::Invite(InviteHostError::Expired))
    ));
    assert_eq!(hive.agent_access_on(second_group, members).await, None);
    commit_admission(&as_manager, role, heads.clone(), None, first.clone())
        .await
        .unwrap();
    let mut rejected = first.clone();
    rejected.status = InviteAdmissionStatus::Rejected;
    assert!(matches!(
        commit_decision(&as_manager, Plan::new(&hive), manager.device, heads.clone(), None, rejected).await,
        Err(HostError::Invite(InviteHostError::Failed(message))) if message.contains("retry")
    ));
    assert!(matches!(
        commit_admission(&as_manager, role, heads, None, second).await,
        Err(HostError::Invite(InviteHostError::Failed(message))) if message.contains("retry")
    ));
    let mut recorded = read_hydrated(&hive, open.manager_meta_doc(), |doc| {
        read_all_datums::<InviteAdmission>(doc)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(recorded.len(), 1);
    let (_, mut decision) = recorded.pop().unwrap();
    assert!(decision.decided_at.take().is_some());
    assert_eq!(decision, first);
    let member_doc = decision.profile_doc.unwrap();
    assert_eq!(
        hive.agent_access_on(first_group, members).await,
        Some(Power::Read)
    );
    assert_eq!(hive.agent_access_on(second_group, members).await, None);
    let entries = read_hydrated(&hive, &open.descriptor().member_list, |doc| {
        read_all_datums::<big_cabinet_core::anchoring::DrawerMember>(doc)
    })
    .await
    .unwrap()
    .unwrap();
    let (_, seat) = entries
        .iter()
        .find(|(slot, _)| slot == &first.offered_group.to_string())
        .unwrap();
    let seat = serde_json::to_value(seat).unwrap();
    assert_eq!(seat["role"], "memberRead");
    // The row binds the member document opaquely; the manager copies nothing into it.
    assert_eq!(seat["doc"], member_doc.to_string());
    assert!(
        !entries
            .iter()
            .any(|(slot, _)| slot == &GroupKey(second_group.to_bytes()).to_string())
    );
    // The member document is controlled only by the member's proxy (its Edit root), not a
    // drawer-side grant.
    let member_doc_id = Identifier::from(crate::hive::document_id(&member_doc).unwrap());
    assert_eq!(
        hive.agent_access_on(first_group, member_doc_id).await,
        Some(Power::Edit)
    );
    as_manager.remove(first_group, None).await.unwrap();
    // Removal revokes standing, not the participant's own document: the binding stops resolving,
    // but the proxy keeps Edit of its own member document.
    assert_eq!(
        hive.agent_access_on(first_group, member_doc_id).await,
        Some(Power::Edit)
    );
    let removed = read_hydrated(&hive, &open.descriptor().member_list, move |doc| {
        read_datum::<big_cabinet_core::anchoring::DrawerMember>(
            doc,
            &first.offered_group.to_string(),
        )
    })
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert!(removed.removed_at.is_some());
    assert_eq!(serde_json::to_value(removed).unwrap()["doc"], seat["doc"]);
    drop((open, as_manager));
    hive.shutdown().await;
}
