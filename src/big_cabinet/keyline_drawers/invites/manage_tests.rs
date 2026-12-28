use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerRef;

use super::*;
use crate::keyline_drawers::descriptor_doc;
use crate::keyline_drawers::found::NewDrawer;
use crate::keyline_drawers::found::Reserved;
use crate::keyline_drawers::found::found_drawer;
use crate::keyline_drawers::test_hive::people;

fn admission(drawer: &DrawerRef, manager: Realm, bid: Realm) -> InviteAdmission {
    InviteAdmission {
        invite_drawer: drawer.drawer.node(),
        invite_realm: bid.group,
        invite_realm_descriptor: drawer.descriptor.clone(),
        bid_doc: drawer.descriptor.clone(),
        offered_group: bid.group,
        profile_doc: None,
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
    let open = OpenDrawer::open(&hive, owner, founded.reference.clone())
        .await
        .unwrap();
    let manager = persons[1].invitee(&hive, owner.drawer).await;
    open.add_member_manager(Identifier::from_bytes(manager.group.0).unwrap())
        .await
        .unwrap();
    let as_manager = OpenDrawer::open(&hive, manager, founded.reference.clone())
        .await
        .unwrap();
    let make_admission = |bid| admission(&founded.reference, manager, bid);
    let first = make_admission(persons[2].invitee(&hive, owner.drawer).await);
    let second = make_admission(persons[3].invitee(&hive, owner.drawer).await);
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
    let details: Profile = serde_json::from_value(serde_json::json!({
        "displayName": "Alice", "pronouns": "she/her"
    }))
    .unwrap();
    let identity: Identity = serde_json::from_value(serde_json::json!({
        "method": {"$type": "org.example.daybook.identity.did", "did": "did:plc:alice", "proof": "unverified"},
        "alsoKnownAs": ["alice.example"], "future": "extension"
    })).unwrap();
    let bid = ResolvedBid {
        offered_group: first.offered_group,
        device_card: String::new(),
        proof: Vec::new(),
        profile: OfferedProfile::Stated(details.clone()),
        identity: Some(identity.clone()),
        expires_at: None,
    };
    // An expiry discovered at commit rolls back even the freshly founded
    // placeholder, the public entry and the membership certificate.
    assert!(matches!(
        commit_admission(
            &as_manager,
            role,
            heads.clone(),
            Some(Timestamp::now()),
            second.clone(),
            &bid,
        )
        .await,
        Err(HostError::Invite(InviteHostError::Expired))
    ));
    assert_eq!(hive.agent_access_on(second_group, members).await, None);
    commit_admission(&as_manager, role, heads.clone(), None, first.clone(), &bid)
        .await
        .unwrap();
    let mut rejected = first.clone();
    rejected.status = InviteAdmissionStatus::Rejected;
    assert!(matches!(
        commit_decision(&as_manager, Plan::new(&hive), manager.device, heads.clone(), None, rejected, Vec::new()).await,
        Err(HostError::Invite(InviteHostError::Failed(message))) if message.contains("retry")
    ));
    assert!(matches!(
        commit_admission(&as_manager, role, heads, None, second, &bid).await,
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
    let profile = decision.profile_doc.take().unwrap();
    assert_eq!(decision, first);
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
    assert_eq!(
        seat["profile"],
        format!("dtxt:datum:{profile}/org.example.daybook.profile/main")
    );
    assert_eq!(
        seat["identity"],
        format!("dtxt:datum:{profile}/org.example.daybook.identity/main")
    );
    let (copied_profile, copied_identity) = read_hydrated(&hive, &profile, |doc| {
        Ok((
            read_datum::<Profile>(doc, "main")?,
            read_datum::<Identity>(doc, "main")?,
        ))
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(copied_profile, Some(details));
    assert_eq!(copied_identity, Some(identity));
    assert!(
        !entries
            .iter()
            .any(|(slot, _)| slot == &GroupKey(second_group.to_bytes()).to_string())
    );
    let profile_id = Identifier::from(crate::hive::document_id(&profile).unwrap());
    assert_eq!(
        hive.agent_access_on(first_group, profile_id).await,
        Some(Power::Edit)
    );
    as_manager.remove_member(first_group).await.unwrap();
    assert_eq!(hive.agent_access_on(first_group, profile_id).await, None);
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
    assert_eq!(
        serde_json::to_value(removed).unwrap()["profile"],
        seat["profile"]
    );
    as_manager
        .add_member(
            first_group,
            big_cabinet_core::drawer::views::MemberLevel::Read,
        )
        .await
        .unwrap();
    as_manager.remove_member(first_group).await.unwrap();
    assert_eq!(hive.agent_access_on(first_group, profile_id).await, None);
    drop((open, as_manager));
    hive.shutdown().await;
}
