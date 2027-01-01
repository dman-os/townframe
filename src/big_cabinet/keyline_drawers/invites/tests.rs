//! Multi-hive protocol and security-invariant tests for keyhive-native drawer invites (ADR 077).

use std::sync::Arc;
use std::time::Duration;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::Change;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::service::SubmittedBidState;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::invite::InviteDocStatus;
use big_cabinet_core::invite::InviteNotice;
use big_cabinet_core::invite::InviteRecord;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::invite::KnownInviteRecordStatus;
use jiff::Timestamp;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::InviteHostError;
use super::InviteNetwork;
use super::doc_ops::read_datum;
use super::doc_ops::read_hydrated;
use crate::authority::DomainAuthority;
use crate::keyline_drawers::follow::follow;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::host::RealmObserver;
use crate::keyline_drawers::signed;
use crate::keyline_drawers::test_hive::NODE;
use crate::keyline_drawers::test_hive::TestNode;
use crate::keyline_drawers::test_hive::index;
use crate::keyline_drawers::test_hive::node;
use crate::keyline_drawers::test_hive::read_note;
use crate::keyline_drawers::test_hive::start_datum_worker;
use crate::keyline_drawers::test_hive::whole;
use crate::keyline_drawers::test_hive::write_note;

mod mesh;
pub(in crate::keyline_drawers) use mesh::Mesh;
pub(in crate::keyline_drawers) use mesh::MeshEndpoint;

fn bob_identity() -> big_cabinet_core::anchoring::Identity {
    use big_cabinet_core::anchoring::Did;
    use big_cabinet_core::anchoring::Identity;
    use big_cabinet_core::anchoring::IdentityMethod;
    Identity {
        method: IdentityMethod::Did(Did {
            did: "did:plc:bob".into(),
            proof: None,
            extra: Default::default(),
        }),
        also_known_as: vec![],
        extra: Default::default(),
    }
}

pub(in crate::keyline_drawers) struct Site {
    pub(in crate::keyline_drawers) test: TestNode,
    pub(in crate::keyline_drawers) drawers: Arc<KeylineDrawers>,
    pub(in crate::keyline_drawers) endpoint: Arc<MeshEndpoint>,
    follow_stop: std::sync::Mutex<Option<service_utils_rs::StopToken>>,
}

impl Site {
    pub(in crate::keyline_drawers) async fn boot(site: usize, mesh: &Mesh) -> Self {
        let test = node(1).await;
        let endpoint = Arc::new(mesh.endpoint(site, &test.hive));
        let drawers = Arc::new(
            KeylineDrawers::open(
                &test.hive,
                test.db.clone(),
                index(&test.db).await,
                Arc::clone(&test.secrets),
                NODE,
                Arc::clone(&endpoint) as Arc<dyn InviteNetwork>,
            )
            .await
            .unwrap(),
        );
        drawers
            .observe_realms(Arc::clone(&endpoint) as Arc<dyn RealmObserver>)
            .await
            .unwrap();
        let site = Self {
            test,
            drawers,
            endpoint,
            follow_stop: std::sync::Mutex::new(None),
        };
        site.start_follow();
        site
    }

    fn start_follow(&self) {
        let mut stop = self.follow_stop.lock().unwrap();
        assert!(stop.is_none());
        let (follow_stop, tasks) = service_utils_rs::StopToken::new();
        let cancel = tasks.clone();
        let (d, h) = (Arc::clone(&self.drawers), Arc::clone(&self.test.hive));
        tasks
            .spawn(async move { follow(d, h, cancel.cancelled()).await.unwrap() })
            .unwrap();
        *stop = Some(follow_stop);
    }

    /// Stop the follow driver (and its Dialer) while keeping this node's endpoint serving.
    async fn stop_follow(&self) {
        let stop = self
            .follow_stop
            .lock()
            .expect("never held across await")
            .take();
        if let Some(stop) = stop {
            stop.stop().await;
        }
    }

    /// Project the rosters this site holds until `drawer` lists `doc`, and check that it is listed
    /// as the drawer's own.
    async fn lists_as_owned(&self, drawer: DrawerId, doc: &DocId) {
        let index = self.drawers.datum_set();
        let (worker, _tasks) = start_datum_worker(index, &self.test.hive).await;
        let mut changes = index.subscribe_changes();
        tokio::time::timeout(Duration::from_secs(15), async {
            while !index.listed(drawer).await.unwrap().contains(doc) {
                changes.changed().await.unwrap();
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{drawer} never listed {doc}"));
        let page = self
            .drawers
            .list_entries(&DomainAuthority::Operator, whole(drawer))
            .await
            .unwrap();
        let item = Item::doc(doc.clone());
        assert!(
            page.changes.iter().any(|change| matches!(
                change,
                Change::Put(put)
                    if put.entry.item == item && put.entry.origin == EntryKind::Owned
            )),
            "{:?}",
            page.changes
        );
        worker.stop().await;
    }

    pub(in crate::keyline_drawers) async fn shutdown(self) {
        self.stop_follow().await;
        self.endpoint.shutdown_all().await;
        drop(self.drawers);
        drop(self.endpoint);
        self.test.hive.shutdown().await;
    }
}

pub(in crate::keyline_drawers) async fn until<F, Fut>(label: &str, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if pred().await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for: {label}"));
}

fn id_of(group: GroupKey) -> Identifier {
    Identifier::from_bytes(group.0).unwrap()
}

/// The reasons `drawers` currently owes a dial for, sorted, as the follow driver derives them.
async fn owed_demand_ids(drawers: &KeylineDrawers) -> Vec<String> {
    let mut ids: Vec<String> = super::invite_demands(drawers)
        .await
        .unwrap()
        .into_iter()
        .map(|demand| demand.id)
        .collect();
    ids.sort();
    ids
}

// Key custody can become visible before the reserved bid is written. No
// submission or collection connection is justified by those keys alone.
async fn assert_reserved_bid_does_not_dial(
    drawers: &KeylineDrawers,
    mut incomplete: crate::keyline_drawers::realm::UnboundRealm,
) {
    incomplete.bid_doc = crate::hive::doc_id(drawers.hive().reserve_doc().id());
    assert!(
        super::demands::pending(drawers, &incomplete, true)
            .await
            .unwrap()
            .is_empty()
    );
}

/// The Drawer node of a drawer `site` is in.
async fn node_of(site: &Site, drawer: DrawerId) -> Identifier {
    site.drawers.node_of(drawer).await.unwrap().unwrap()
}

async fn assert_zero_target_invite_edges(
    alice: &Site,
    target: DrawerId,
    invite_drawer: DrawerId,
) -> (
    InviteRecord,
    big_cabinet_core::drawer::node::DrawerDescriptor,
) {
    let target_open = alice.drawers.open_drawer(target).await.unwrap();
    let desc = target_open.descriptor().clone();
    let mut target_nodes = vec![
        target_open.node(),
        id_of(alice.drawers.realm(target).await.unwrap().group),
    ];
    for role in &desc.roles {
        target_nodes.push(id_of(role.node));
    }
    let record: InviteRecord = read_hydrated(&alice.test.hive, target_open.manager_meta_doc(), {
        let slot = invite_drawer.to_string();
        move |doc| read_datum::<InviteRecord>(doc, &slot)
    })
    .await
    .unwrap()
    .flatten()
    .unwrap();
    let (usher_id, owner_steward, owner_device) = alice
        .drawers
        .import_record_custody(&record, true)
        .await
        .unwrap();
    let invite_principals = [
        node_of(alice, invite_drawer).await,
        id_of(record.owner_group),
        Identifier::from(owner_steward),
        Identifier::from(owner_device),
        id_of(record.reader_id),
        Identifier::from(usher_id),
    ];
    for &t_node in &target_nodes {
        for &inv_node in &invite_principals {
            assert_eq!(
                alice.test.hive.agent_access_on(inv_node, t_node).await,
                None,
                "invite principal must hold zero standing in target drawer graph"
            );
            assert_eq!(
                alice.test.hive.agent_access_on(t_node, inv_node).await,
                None,
                "target drawer principal must hold zero standing in invite graph"
            );
        }
    }
    (record, desc)
}

#[tokio::test(flavor = "multi_thread")]
async fn multi_invitee_isolation_reader_reuse_and_bulletin_board_close() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let carol = Site::boot(2, &mesh).await;

    let target: DrawerId = alice
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let issued = alice
        .drawers
        .issue_invite(IssueInvite {
            host: None,
            capability: None,
            drawer: target,
            grant_role: KnownInviteGrantRole::MemberEdit,
            notice: InviteNotice {
                title: Some("Project Oak".into()),
                summary: Some("Shared workspace".into()),
                extra: Default::default(),
            },
            expires_at: None,
            base_url: Some("https://daybook.example/join".into()),
        })
        .await
        .unwrap();

    // Verify zero Keyline authority edges between the target drawer's graph and any invite object.
    let (record, desc) =
        assert_zero_target_invite_edges(&alice, target, issued.invite_drawer).await;

    // Both Bob and Carol open the same URL-fragment invite link sequentially (proving transient
    // `reader_id` unserve/close prevents `conns[0]` starvation on `D_io`) and submit isolated bids.
    let url = issued.invite_url.as_deref().unwrap();
    let bob_opened = bob.drawers.open_invite(url).await.unwrap();
    assert_eq!(
        bob_opened.invite.notice.title.as_deref(),
        Some("Project Oak")
    );
    let carol_opened = carol.drawers.open_invite(url).await.unwrap();
    assert_eq!(carol_opened.invite_drawer, issued.invite_drawer);
    assert_eq!(carol_opened.invite, bob_opened.invite);

    let bob_bid = bob
        .drawers
        .submit_invite_bid(SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: url.to_owned(),
            display_name: Some("Bob".into()),
            identity: Some(bob_identity()),
        })
        .await
        .unwrap();
    let carol_bid = carol
        .drawers
        .submit_invite_bid(SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: issued.invite_link.clone(),
            display_name: Some("Carol".into()),
            identity: None,
        })
        .await
        .unwrap();

    // Multi-invitee isolation: neither invitee can see or access the other's bid realm or bid doc.
    for who in bob.test.hive.individuals() {
        assert_eq!(
            bob.test
                .hive
                .agent_access_on(
                    Identifier::from(who),
                    node_of(&carol, carol_bid.invite_realm).await,
                )
                .await,
            None
        );
    }
    for who in carol.test.hive.individuals() {
        assert_eq!(
            carol
                .test
                .hive
                .agent_access_on(
                    Identifier::from(who),
                    node_of(&bob, bob_bid.invite_realm).await,
                )
                .await,
            None
        );
    }

    // Alice's usher discovers both pending bids.
    until("alice sees both pending bids", || async {
        alice
            .drawers
            .list_invites(target)
            .await
            .map(|res| res.invites.len() == 1 && res.invites[0].pending_bids.len() == 2)
            .unwrap_or(false)
    })
    .await;

    // Admit Bob's bid; re-admitting Bob fails with DuplicateBid, and Carol's separate bid is
    // admitted too because the invite carries no admission cap.
    alice
        .drawers
        .manage_invite(
            target,
            InviteAction::AdmitBid {
                invite_drawer: issued.invite_drawer,
                invite_realm: bob_bid.invite_realm,
                grant_role: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        alice
            .drawers
            .manage_invite(
                target,
                InviteAction::AdmitBid {
                    invite_drawer: issued.invite_drawer,
                    invite_realm: bob_bid.invite_realm,
                    grant_role: None,
                },
            )
            .await,
        Err(HostError::Invite(InviteHostError::DuplicateBid))
    ));
    alice
        .drawers
        .manage_invite(
            target,
            InviteAction::AdmitBid {
                invite_drawer: issued.invite_drawer,
                invite_realm: carol_bid.invite_realm,
                grant_role: None,
            },
        )
        .await
        .unwrap();

    // Bob's follower verifies `invite_commitment` and binds `G''` to `target`.
    until("bob binds admitted drawer", || async {
        bob.drawers.list_drawers().await.unwrap().iter().any(|v| {
            v.drawer == target
                && v.standing
                    == Standing::Member {
                        level: MemberLevel::Edit,
                    }
        })
    })
    .await;
    // Plain member Bob holds zero standing on `ManagerMeta`.
    let bob_realm = bob.drawers.realm(target).await.unwrap();
    let manager_meta_node =
        Identifier::from_bytes(desc.manager_meta.to_bytes32().unwrap()).unwrap();
    assert_eq!(
        alice
            .test
            .hive
            .agent_access_on(id_of(bob_realm.group), manager_meta_node)
            .await,
        None,
        "plain members must hold no standing over ManagerMeta"
    );

    // Bulletin-board invariant: closing the invite marks it Closed and revokes `reader_id` without
    // affecting Bob's standing in `target`.
    alice
        .drawers
        .manage_invite(
            target,
            InviteAction::Close {
                invite_drawer: issued.invite_drawer,
            },
        )
        .await
        .unwrap();
    let listed = alice.drawers.list_invites(target).await.unwrap();
    assert_eq!(
        listed.invites[0].status.known(),
        Some(KnownInviteRecordStatus::Closed)
    );
    assert_eq!(
        alice
            .test
            .hive
            .agent_access_on(
                id_of(record.reader_id),
                node_of(&alice, issued.invite_drawer).await,
            )
            .await,
        None,
        "closing an invite revokes its invite reader"
    );
    let invite_after: big_cabinet_core::invite::Invite =
        read_hydrated(&alice.test.hive, &record.invite_doc, |doc| {
            read_datum(doc, "main")
        })
        .await
        .unwrap()
        .flatten()
        .unwrap();
    assert_eq!(invite_after.status, InviteDocStatus::Closed);
    assert_eq!(
        alice
            .test
            .hive
            .agent_access_on(id_of(bob_realm.group), node_of(&alice, target).await)
            .await,
        Some(Power::Edit),
        "closing the invite must not affect already-admitted members"
    );

    carol.shutdown().await;
    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bid_realm_rooting_two_documents_is_hidden_and_refused_not_guessed() {
    use big_cabinet_core::invite::InviteBid;
    use big_cabinet_core::invite::InviteKind;
    use big_hive::Principal;

    use super::doc_ops::stage_datum;
    use crate::hive::Founding;

    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;

    let target: DrawerId = alice
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let issued = alice
        .drawers
        .issue_invite(IssueInvite {
            host: None,
            capability: None,
            drawer: target,
            grant_role: KnownInviteGrantRole::MemberEdit,
            notice: InviteNotice {
                title: Some("Project Cedar".into()),
                summary: None,
                extra: Default::default(),
            },
            expires_at: None,
            base_url: None,
        })
        .await
        .unwrap();

    let url = issued.invite_link.as_str();
    let bob_bid = bob
        .drawers
        .submit_invite_bid(SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: url.to_owned(),
            display_name: Some("Bob".into()),
            identity: None,
        })
        .await
        .unwrap();

    until("alice sees bob's bid", || async {
        alice
            .drawers
            .list_invites(target)
            .await
            .map(|res| res.invites.len() == 1 && res.invites[0].pending_bids.len() == 1)
            .unwrap_or(false)
    })
    .await;

    // Bob roots a second document in the same bid realm, as any writer holding Edit on the realm
    // could (a retry that reused the realm, or a future "update your bid"). The realm is the
    // attempt's identity, so two documents leave no way to know which one is the bid.
    let bid_drawer_node = node_of(&bob, bob_bid.invite_realm).await;
    let mut writer = None;
    for who in bob.test.hive.individuals() {
        if bob
            .test
            .hive
            .agent_access_on(Identifier::from(who), bid_drawer_node)
            .await
            == Some(Power::Edit)
        {
            writer = Some(who);
            break;
        }
    }
    let writer = writer.expect("the bid realm's founder device holds Edit on the bid drawer");
    let extra = bob.test.hive.reserve_doc();
    let history = stage_datum(
        "main",
        &InviteBid {
            kind: InviteKind::DrawerInvite,
            offered_group: bob_bid.offered_group,
            node: super::document::reference::<big_cabinet_core::anchoring::NodeTicket>("device"),
            proof: Vec::new(),
            profile: None,
            expires_at: None,
            identity: None,
            extra: Default::default(),
        },
    )
    .unwrap();
    Founding::new()
        .rooted(vec![(Principal::Id(bid_drawer_node), Power::Edit)])
        .with_history(history)
        .reserved(&extra)
        .found(&bob.test.hive, writer)
        .await
        .unwrap();

    // Alice's usher learns of the second document and the realm stops naming one bid, so listing
    // drops it rather than showing either document.
    until("alice hides the ambiguous bid realm", || async {
        alice
            .drawers
            .list_invites(target)
            .await
            .map(|res| res.invites.len() == 1 && res.invites[0].pending_bids.is_empty())
            .unwrap_or(false)
    })
    .await;

    // Both decisions refuse the realm instead of picking a document, and neither writes a grant.
    let invite_realm = bob_bid.invite_realm;
    let assert_ambiguous = |result: Result<(), HostError>| match result {
        Err(HostError::Invite(InviteHostError::AmbiguousBid(realm))) => {
            assert_eq!(realm, invite_realm);
        }
        other => panic!("expected AmbiguousBid for {invite_realm:?}, got {other:?}"),
    };
    assert_ambiguous(
        alice
            .drawers
            .manage_invite(
                target,
                InviteAction::AdmitBid {
                    invite_drawer: issued.invite_drawer,
                    invite_realm,
                    grant_role: None,
                },
            )
            .await,
    );
    assert_ambiguous(
        alice
            .drawers
            .manage_invite(
                target,
                InviteAction::RejectBid {
                    invite_drawer: issued.invite_drawer,
                    invite_realm,
                },
            )
            .await,
    );
    assert_eq!(
        alice
            .test
            .hive
            .agent_access_on(id_of(bob_bid.offered_group), node_of(&alice, target).await)
            .await,
        None,
        "an ambiguous realm must not be granted standing in the target drawer"
    );
    assert_eq!(
        alice.drawers.list_invites(target).await.unwrap().invites[0]
            .pending_bids
            .len(),
        0
    );

    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}

/// Bob at his own site, admitted to Alice's drawer by an invite granting `grant`, once he holds it
/// at `standing`.
async fn admitted(grant: KnownInviteGrantRole, standing: Standing) -> (Mesh, Site, Site, DrawerId) {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let target = alice
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let issued = alice
        .drawers
        .issue_invite(IssueInvite {
            capability: None,
            drawer: target,
            grant_role: grant,
            notice: InviteNotice::default(),
            expires_at: None,
            base_url: None,
            host: None,
        })
        .await
        .unwrap();
    let bid = bob
        .drawers
        .submit_invite_bid(SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: issued.invite_link.clone(),
            display_name: Some("Bob".into()),
            identity: None,
        })
        .await
        .unwrap();
    until("alice sees the bid", || async {
        alice
            .drawers
            .list_invites(target)
            .await
            .map(|res| res.invites.len() == 1 && res.invites[0].pending_bids.len() == 1)
            .unwrap_or(false)
    })
    .await;
    alice
        .drawers
        .manage_invite(
            target,
            InviteAction::AdmitBid {
                invite_drawer: issued.invite_drawer,
                invite_realm: bid.invite_realm,
                grant_role: None,
            },
        )
        .await
        .unwrap();
    until("bob binds the drawer", || async {
        bob.drawers
            .list_drawers()
            .await
            .unwrap()
            .iter()
            .any(|view| view.drawer == target && view.standing == standing)
    })
    .await;
    (mesh, alice, bob, target)
}

/// Alice writes into her drawer's cipher metadata doc. Answers its id.
async fn write_cipher_meta(alice: &Site, target: DrawerId) -> big_cabinet_core::DocId {
    let open = alice.drawers.open_drawer(target).await.unwrap();
    let doc = open.cipher_meta_doc().unwrap().clone();
    write_note(&alice.test.hive, &doc, open.acting().device, "members only")
        .await
        .unwrap();
    doc
}

/// The docs `site` leases as metadata of the drawers it is in, as its follow driver derives them.
async fn metadata_docs(site: &Site) -> Vec<big_cabinet_core::DocId> {
    site.drawers
        .metadata_interests(&mut Default::default())
        .await
        .unwrap()
        .into_iter()
        .map(|(_, doc)| doc)
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_member_syncs_and_reads_the_cipher_metadata() {
    let (mesh, alice, bob, target) = admitted(
        KnownInviteGrantRole::MemberRead,
        Standing::Member {
            level: MemberLevel::Read,
        },
    )
    .await;
    let doc = write_cipher_meta(&alice, target).await;
    until("bob reads the cipher metadata", || async {
        read_note(&bob.test.hive, &doc).await.as_deref() == Some("members only")
    })
    .await;
    assert!(metadata_docs(&bob).await.contains(&doc));
    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}

/// A roster shard is linked by the root, so nobody asks for it by the drawer's id. A member's node has
/// to fetch it from the link to list what only the shard states.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_fetches_the_roster_shards_and_lists_what_they_state() {
    use crate::keyline_drawers::members::tests::found_test_shard;
    use crate::keyline_drawers::members::tests::link_test_shard;
    use crate::keyline_drawers::test_hive::doc_entry;

    let read = Standing::Member {
        level: MemberLevel::Read,
    };
    let (mesh, alice, bob, target) = admitted(KnownInviteGrantRole::MemberRead, read).await;
    let hive = &alice.test.hive;
    let open = alice.drawers.open_drawer(target).await.unwrap();
    let realm = *open.acting();
    let (shard, shard_doc) = found_test_shard(hive, realm, &open, None).await;
    let doc = hive.create_doc(realm.device, big_hive::NewDoc::default());
    let doc = crate::hive::doc_id(doc.await.unwrap());
    signed::edit(hive, realm.device, &shard, vec![doc_entry(&doc)])
        .await
        .unwrap();
    let root = open.verified_roster_source().await.unwrap();
    link_test_shard(hive, realm.device, root, &shard).await;
    drop(open);
    let (worker, _tasks) = start_datum_worker(bob.drawers.datum_set(), &bob.test.hive).await;

    until("bob lists what the shard states", || async {
        let listed = bob.drawers.datum_set().listed(target).await.unwrap();
        listed.contains(&doc)
    })
    .await;
    let wanted = metadata_docs(&bob).await;
    assert!(wanted.contains(&crate::hive::doc_id(shard_doc)));
    worker.stop().await;
    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}

/// Admitting a bid under a `relay` invite grants the Relays role: the admitted realm stands in
/// the drawer as `Standing::Relay`, not as a member, so it mirrors without reading.
#[tokio::test(flavor = "multi_thread")]
async fn a_relay_invite_admits_the_realm_into_the_relays_role() {
    let (mesh, alice, bob, target) = admitted(KnownInviteGrantRole::Relay, Standing::Relay).await;
    // The relay reads the descriptor that names the cipher metadata doc and carries the
    // member list beside it, but neither asks for nor holds the doc.
    let doc = write_cipher_meta(&alice, target).await;
    let open = bob.drawers.open_drawer(target).await.unwrap();
    let list = open.descriptor().member_list.clone();
    assert_eq!(open.cipher_meta_doc(), Some(&doc));
    let list_id = crate::hive::document_id(&list).unwrap();
    until("the relay holds the member list's ciphertext", || async {
        bob.test
            .hive
            .doc_head_state(&list_id)
            .await
            .is_some_and(|head| head.tree_rev > 0)
    })
    .await;
    assert!(
        !open.readable_by_realm(list_id).await,
        "a relay is not told who is in the drawer"
    );
    assert!(matches!(
        open.list_members().await,
        Err(crate::keyline_drawers::members::DrawerError::Unreadable)
    ));
    let source = open.descriptor().roster.as_ref().unwrap();
    until("the relay has fetched the verified roster", || async {
        read_hydrated(&bob.test.hive, source, |_| Ok(()))
            .await
            .unwrap()
            .is_some()
    })
    .await;
    let wanted = metadata_docs(&bob).await;
    assert!(wanted.contains(source));
    assert!(wanted.contains(&list));
    assert!(!wanted.contains(&doc));
    let document = crate::hive::document_id(&doc).unwrap();
    assert!(
        bob.test
            .hive
            .doc_head_state(&document)
            .await
            .is_none_or(|head| head.tree_rev == 0),
        "no ciphertext of it reached the relay"
    );
    let docs = crate::keyline_drawers::titles::tests::Docs::boot(&bob.drawers).await;
    docs.read(&open.drawer().doc()).await.unwrap();
    assert_eq!(
        docs.read(&doc).await,
        Err(big_cabinet_core::doc::DocsError::Denied)
    );
    docs.stop().await;
    drop(open);
    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn close_refuses_to_mark_the_record_closed_without_the_invite_descriptor() {
    use super::doc_ops::edit_hydrated;
    use super::doc_ops::write_datum;

    let mesh = Mesh::start();
    let owner = Site::boot(0, &mesh).await;
    let drawer = owner
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let issued = owner
        .drawers
        .issue_invite(IssueInvite {
            host: None,
            capability: None,
            drawer,
            grant_role: KnownInviteGrantRole::MemberRead,
            notice: InviteNotice::default(),
            expires_at: None,
            base_url: None,
        })
        .await
        .unwrap();
    let open = owner.drawers.open_drawer(drawer).await.unwrap();
    let invite_drawer = issued.invite_drawer;
    let slot = invite_drawer.to_string();
    let mut record = read_hydrated(&owner.test.hive, open.manager_meta_doc(), {
        let slot = slot.clone();
        move |doc| read_datum::<InviteRecord>(doc, &slot)
    })
    .await
    .unwrap()
    .flatten()
    .unwrap();
    // Model a record that arrived before its invite descriptor. Its custody alone cannot close it.
    let undelivered = crate::hive::doc_id(owner.test.hive.reserve_doc().id());
    let undelivered = DrawerId::of(&undelivered).unwrap();
    record.invite_drawer = undelivered;
    let slot = undelivered.to_string();
    edit_hydrated(
        &owner.test.hive,
        open.manager_meta_doc(),
        open.acting().device,
        move |tx| write_datum(tx, &slot, &record),
    )
    .await
    .unwrap();
    let close = owner
        .drawers
        .manage_invite(
            drawer,
            InviteAction::Close {
                invite_drawer: undelivered,
            },
        )
        .await;
    assert!(close.is_err(), "closing without the descriptor must fail");
    let listed = owner.drawers.list_invites(drawer).await.unwrap();
    assert_eq!(listed.invites.len(), 2);
    for invite in listed.invites {
        assert_eq!(invite.status.known(), Some(KnownInviteRecordStatus::Open));
    }
    drop(open);
    owner.shutdown().await;
    mesh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn commitment_mismatch_discards_unbound_proxy_and_expiry_holds() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;

    let real_drawer = alice
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let decoy_drawer = alice
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();

    // 1. Expired invite is openable at the front door, refused at admission.
    let expired = alice
        .drawers
        .issue_invite(IssueInvite {
            host: None,
            capability: None,
            drawer: real_drawer,
            grant_role: KnownInviteGrantRole::MemberRead,
            notice: InviteNotice {
                title: Some("Expired".into()),
                summary: None,
                extra: Default::default(),
            },
            expires_at: Some(
                Timestamp::now()
                    .checked_sub(Duration::from_secs(60))
                    .unwrap(),
            ),
            base_url: None,
        })
        .await
        .unwrap();
    let expired_bid = bob
        .drawers
        .submit_invite_bid(SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: expired.invite_link.clone(),
            display_name: None,
            identity: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        alice
            .drawers
            .manage_invite(
                real_drawer,
                InviteAction::AdmitBid {
                    invite_drawer: expired.invite_drawer,
                    invite_realm: expired_bid.invite_realm,
                    grant_role: None,
                },
            )
            .await,
        Err(HostError::Invite(InviteHostError::Expired))
    ));

    // 2. Commitment mismatch: Alice admits Bob's fresh `G''` to `decoy_drawer` instead of
    // `real_drawer`. Bob's follower detects the mismatch and discards `G''`.
    let valid = alice
        .drawers
        .issue_invite(IssueInvite {
            host: None,
            capability: None,
            drawer: real_drawer,
            grant_role: KnownInviteGrantRole::MemberEdit,
            notice: InviteNotice {
                title: Some("Real".into()),
                summary: None,
                extra: Default::default(),
            },
            expires_at: None,
            base_url: None,
        })
        .await
        .unwrap();
    let spoofed_bid = bob
        .drawers
        .submit_invite_bid(SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: valid.invite_link.clone(),
            display_name: Some("Bob".into()),
            identity: None,
        })
        .await
        .unwrap();
    assert!(
        bob.drawers
            .realms()
            .unbound_realms()
            .await
            .unwrap()
            .iter()
            .any(|u| u.group == spoofed_bid.offered_group)
    );

    // Wait for Alice's usher to ingest the bid so we can read `G''`'s proof and admit `G''` to `decoy_drawer`.
    until("alice receives spoofed_bid", || async {
        alice
            .drawers
            .list_invites(real_drawer)
            .await
            .map(|res| {
                res.invites
                    .iter()
                    .any(|i| i.invite_drawer == valid.invite_drawer && i.pending_bids.len() == 1)
            })
            .unwrap_or(false)
    })
    .await;

    let bob_unbound_device = bob
        .drawers
        .realms()
        .unbound_realms()
        .await
        .unwrap()
        .into_iter()
        .find(|u| u.group == spoofed_bid.offered_group)
        .unwrap()
        .device;
    let bob_unbound_steward = bob
        .drawers
        .realms()
        .unbound_realms()
        .await
        .unwrap()
        .into_iter()
        .find(|u| u.group == spoofed_bid.offered_group)
        .unwrap()
        .steward;
    let device_card = bob
        .test
        .hive
        .local_keyhive_contact_card(bob_unbound_device)
        .await;
    let proof = bob
        .test
        .hive
        .keyhive_events_of(bob_unbound_steward, id_of(spoofed_bid.offered_group))
        .await;
    let decoy_open = alice.drawers.open_drawer(decoy_drawer).await.unwrap();
    alice
        .test
        .hive
        .receive_keyhive_contact_card(decoy_open.acting().steward, &device_card)
        .await
        .unwrap();
    alice
        .test
        .hive
        .welcome_keyhive_events(
            decoy_open.acting().steward,
            id_of(spoofed_bid.offered_group),
            Identifier::from(device_card.id()),
            &proof,
        )
        .await
        .unwrap();
    decoy_open
        .admit(
            id_of(spoofed_bid.offered_group),
            KnownInviteGrantRole::MemberEdit,
        )
        .await
        .unwrap();
    alice
        .endpoint
        .connect_individual(
            &[MeshEndpoint::addr(1)],
            GroupKey(Identifier::from(decoy_open.acting().device).to_bytes()),
            &device_card.to_bytes(),
        )
        .await
        .unwrap();

    until("bob discards mismatched unbound proxy", || async {
        bob.drawers
            .realms()
            .unbound_realms()
            .await
            .unwrap()
            .into_iter()
            .all(|u| u.group != spoofed_bid.offered_group)
    })
    .await;
    assert!(
        bob.drawers
            .list_drawers()
            .await
            .unwrap()
            .iter()
            .all(|d| d.drawer != decoy_drawer),
        "bob must never bind the wrong drawer on commitment mismatch"
    );

    drop(decoy_open);
    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_surviving_manager_receives_invites_issued_after_rotation() {
    utils_rs::testing::setup_tracing_once();
    let mesh = Mesh::start();
    let owner = Site::boot(0, &mesh).await;
    let removed = Site::boot(1, &mesh).await;
    let survivor = Site::boot(2, &mesh).await;
    let drawer = owner
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let mut open = owner.drawers.open_drawer(drawer).await.unwrap();
    let manager_doc = crate::hive::document_id(open.manager_meta_doc()).unwrap();
    let owner_device = Identifier::from(open.acting().device);
    let owner_card = owner
        .test
        .hive
        .local_keyhive_contact_card(open.acting().device)
        .await;

    for manager in [&removed, &survivor] {
        let offer = manager.drawers.prepare_admission(drawer).await.unwrap();
        let group = id_of(offer.group);
        let device = Identifier::from(offer.card.id());
        owner
            .test
            .hive
            .receive_keyhive_contact_card(open.acting().steward, &offer.card)
            .await
            .unwrap();
        owner
            .test
            .hive
            .welcome_keyhive_events(open.acting().steward, group, device, &offer.proof)
            .await
            .unwrap();
        open.admit(group, KnownInviteGrantRole::MemberManager)
            .await
            .unwrap();
        owner
            .endpoint
            .connect_individual(
                &[MeshEndpoint::addr(manager.endpoint.site)],
                GroupKey(owner_device.to_bytes()),
                &offer.card.to_bytes(),
            )
            .await
            .unwrap();
    }

    let issue = |site: &Site| {
        let drawers = Arc::clone(&site.drawers);
        async move {
            drawers
                .issue_invite(IssueInvite {
                    host: None,
                    capability: None,
                    drawer,
                    grant_role: KnownInviteGrantRole::MemberRead,
                    notice: InviteNotice::default(),
                    expires_at: None,
                    base_url: None,
                })
                .await
                .unwrap()
                .invite_drawer
        }
    };
    let before = issue(&owner).await;
    for manager in [&removed, &survivor] {
        until("manager sees the original invite", || async {
            manager
                .drawers
                .list_invites(drawer)
                .await
                .is_ok_and(|listed| {
                    listed
                        .invites
                        .iter()
                        .any(|view| view.invite_drawer == before)
                })
        })
        .await;
    }

    let departed = removed.drawers.realm(drawer).await.unwrap();
    let tree_rev_before = removed
        .test
        .hive
        .doc_head_state(&manager_doc)
        .await
        .unwrap()
        .tree_rev;
    // Keep the departed manager on stale credentials while the owner rotates and writes.
    removed.endpoint.unserve(departed.device).await;
    open.remove(id_of(departed.group), None).await.unwrap();
    assert_eq!(
        owner
            .test
            .hive
            .agent_access_on(
                Identifier::from(departed.device),
                Identifier::from(manager_doc),
            )
            .await,
        None,
        "the owner removed the real realm device from ManagerMeta",
    );
    let after = issue(&owner).await;
    // The new role, descriptor and ManagerMeta can arrive in any order. Track
    // all three without querying the manager in a timer loop. If convergence
    // stalls, the last move identifies which dependency is still missing.
    let mut moves = survivor.test.hive.moves();
    let manager = survivor.drawers.realm(drawer).await.unwrap();
    let descriptor = crate::hive::document_id(&drawer.doc()).unwrap();
    let expected_manager = owner.test.hive.tree_heads(&manager_doc).await;
    let expected_descriptor = owner.test.hive.tree_heads(&descriptor).await;
    loop {
        let result = survivor.drawers.list_invites(drawer).await;
        if result.as_ref().is_ok_and(|listed| {
            listed
                .invites
                .iter()
                .any(|view| view.invite_drawer == after)
        }) {
            break;
        }
        let hive = &survivor.test.hive;
        let standing = hive
            .agent_access_on(manager.device.into(), manager_doc.into())
            .await;
        let descriptor_current = hive.tree_heads(&descriptor).await == expected_descriptor;
        let manager_current = hive.tree_heads(&manager_doc).await == expected_manager;
        tracing::info!(?standing, descriptor_current, manager_current, error = ?result.err(),
            "surviving manager waiting for the post-rotation invite");
        moves.changed().await.unwrap();
    }
    // A surviving non-owner manager can write the same rooted metadata document too.
    let from_survivor = issue(&survivor).await;
    until("owner sees the surviving manager's invite", || async {
        owner
            .drawers
            .list_invites(drawer)
            .await
            .unwrap()
            .invites
            .iter()
            .any(|view| view.invite_drawer == from_survivor)
    })
    .await;

    assert_eq!(
        removed
            .test
            .hive
            .agent_access_on(
                Identifier::from(departed.device),
                Identifier::from(manager_doc),
            )
            .await,
        Some(Power::Edit),
        "the disconnected manager still holds stale standing"
    );
    removed.endpoint.serve(departed.device).await;
    removed
        .endpoint
        .connect_individual(
            &[MeshEndpoint::addr(owner.endpoint.site)],
            GroupKey(Identifier::from(departed.device).to_bytes()),
            &owner_card.to_bytes(),
        )
        .await
        .unwrap();
    let pull = removed
        .test
        .hive
        .sync_doc_with_peer(departed.device, manager_doc, owner_device)
        .await;
    assert!(
        matches!(
            pull,
            Err(big_hive::SyncDocError::Unauthorized | big_hive::SyncDocError::Policy { .. })
        ),
        "the post-rotation ManagerMeta pull must be refused: {pull:?}"
    );
    assert_eq!(
        removed
            .test
            .hive
            .doc_head_state(&manager_doc)
            .await
            .unwrap()
            .tree_rev,
        tree_rev_before,
        "new ManagerMeta content must not land on the removed manager"
    );
    removed
        .test
        .hive
        .sync_keyhive_with_peer(departed.device, owner_device)
        .await
        .unwrap();
    assert_eq!(
        removed
            .test
            .hive
            .agent_access_on(
                Identifier::from(departed.device),
                Identifier::from(manager_doc),
            )
            .await,
        None,
        "the departed manager learns the revocation, not the new record",
    );

    drop(open);
    survivor.shutdown().await;
    removed.shutdown().await;
    owner.shutdown().await;
    mesh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn admitted_participant_edits_placeholder_profile_offline_and_removal_revokes_it() {
    use big_cabinet_core::profile::Profile;

    use super::doc_ops::edit_hydrated;
    use super::doc_ops::write_datum;

    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;

    let target: DrawerId = alice
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let issued = alice
        .drawers
        .issue_invite(IssueInvite {
            host: None,
            capability: None,
            drawer: target,
            grant_role: KnownInviteGrantRole::MemberEdit,
            notice: InviteNotice {
                title: Some("Project Elm".into()),
                summary: None,
                extra: Default::default(),
            },
            expires_at: None,
            base_url: None,
        })
        .await
        .unwrap();
    let bob_bid = bob
        .drawers
        .submit_invite_bid(SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: issued.invite_link.clone(),
            display_name: Some("Bob".into()),
            identity: Some(bob_identity()),
        })
        .await
        .unwrap();
    until("alice sees bob's bid", || async {
        alice
            .drawers
            .list_invites(target)
            .await
            .map(|listed| {
                listed.invites.iter().any(|invite| {
                    invite.invite_drawer == issued.invite_drawer && invite.pending_bids.len() == 1
                })
            })
            .unwrap_or(false)
    })
    .await;
    alice
        .drawers
        .manage_invite(
            target,
            InviteAction::AdmitBid {
                invite_drawer: issued.invite_drawer,
                invite_realm: bob_bid.invite_realm,
                grant_role: None,
            },
        )
        .await
        .unwrap();

    // The admission decision names the profile document minted in the same plan.
    let listed = alice.drawers.list_invites(target).await.unwrap();
    let admission = listed.invites[0]
        .admissions
        .iter()
        .find(|admission| admission.offered_group == bob_bid.offered_group)
        .expect("the admitted bid is listed");
    assert_eq!(
        admission.status.known(),
        Some(big_cabinet_core::invite::KnownInviteAdmissionStatus::Admitted)
    );
    let profile_doc = admission
        .profile_doc
        .clone()
        .expect("admission names a profile");

    until("bob binds the drawer", || async {
        bob.drawers
            .list_drawers()
            .await
            .unwrap()
            .iter()
            .any(|view| {
                view.drawer == target
                    && view.standing
                        == Standing::Member {
                            level: MemberLevel::Edit,
                        }
            })
    })
    .await;
    let bob_realm = bob.drawers.realm(target).await.unwrap();
    // The drawer-rooted profile arrives with the admission and is listed as an owned document.
    until("bob receives the placeholder profile", || async {
        read_hydrated(&bob.test.hive, &profile_doc, |doc| {
            read_datum::<Profile>(doc, "main")
        })
        .await
        .unwrap()
        .flatten()
        .is_some()
    })
    .await;
    bob.lists_as_owned(target, &profile_doc).await;
    let profile = read_hydrated(&bob.test.hive, &profile_doc, |doc| {
        read_datum::<Profile>(doc, "main")
    })
    .await
    .unwrap()
    .flatten()
    .unwrap();
    assert_eq!(profile.display_name.as_deref(), Some("Bob"));
    assert!(!profile.extra.contains_key("didClaim"));
    let identity = read_hydrated(&bob.test.hive, &profile_doc, |doc| {
        read_datum::<big_cabinet_core::anchoring::Identity>(doc, "main")
    })
    .await
    .unwrap()
    .flatten()
    .unwrap();
    let big_cabinet_core::anchoring::IdentityMethod::Did(did) = identity.method else {
        panic!("the admission copied the bid's DID");
    };
    assert_eq!(did.did, "did:plc:bob");

    // The manager's node stops participating; Bob can still maintain the profile through the
    // Edit grant carried by his bound realm device (ADR 086 section 4).
    alice.stop_follow().await;
    let mut updated = profile;
    updated.display_name = Some("Bob Offline".into());
    edit_hydrated(&bob.test.hive, &profile_doc, bob_realm.device, move |tx| {
        write_datum(tx, "main", &updated)
    })
    .await
    .unwrap();
    let reread = read_hydrated(&bob.test.hive, &profile_doc, |doc| {
        read_datum::<Profile>(doc, "main")
    })
    .await
    .unwrap()
    .flatten()
    .unwrap();
    assert_eq!(reread.display_name.as_deref(), Some("Bob Offline"));

    // Removing the participant revokes the role grant and the direct profile grant together
    // (ADR 086 section 3, ADR 085 section 7).
    let mut open = alice.drawers.open_drawer(target).await.unwrap();
    open.remove(id_of(bob_realm.group), None).await.unwrap();
    let profile_node =
        Identifier::from_bytes(profile_doc.to_bytes32().expect("a doc id is 32 bytes")).unwrap();
    assert_eq!(
        alice
            .test
            .hive
            .agent_access_on(id_of(bob_realm.group), node_of(&alice, target).await)
            .await,
        None,
        "removing the member revokes standing in the drawer"
    );
    assert_eq!(
        alice
            .test
            .hive
            .agent_access_on(id_of(bob_realm.group), profile_node)
            .await,
        None,
        "removing the member revokes the direct profile Edit grant"
    );

    drop(open);
    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}

// Interrupt collection after the graph has arrived but before the follower
// can request the descriptor. No manager node dials Bob on either connection.
async fn interrupt_collection(
    alice: &Site,
    bob: &Site,
    target: DrawerId,
    attempt: &crate::keyline_drawers::realm::UnboundRealm,
) {
    bob.stop_follow().await;
    // Ordinary peers can pull history even without a follower. Disable those
    // pulls on this connection only, leaving authenticated grant sync intact.
    bob.endpoint.serve_graph_only(attempt.device).await;
    assert_eq!(bob.drawers.collect_pending_admissions().await.unwrap(), 1);
    let owner = alice.drawers.realm(target).await.unwrap();
    bob.test
        .hive
        .sync_keyhive_with_peer(attempt.device, owner.device.into())
        .await
        .unwrap();
    bob.endpoint.unserve(attempt.device).await;
    assert_eq!(
        crate::keyline_drawers::found::drawer_node(&bob.test.hive, target).await,
        alice.drawers.node_of(target).await.unwrap()
    );
    let descriptor = crate::hive::document_id(&target.doc()).unwrap();
    assert!(
        bob.test
            .hive
            .doc_head_state(&descriptor)
            .await
            .is_none_or(|head| head.tree_rev == 0)
    );
    bob.drawers.follow_admitted().await.unwrap();
    assert!(
        owed_demand_ids(&bob.drawers)
            .await
            .contains(&format!("invite-collect:{}:0", attempt.group)),
        "graph-only admission must not consume the last collection route"
    );
    assert!(bob.drawers.realms().get(target).await.unwrap().is_none());

    // A fresh follower must rederive the contact and descriptor interest and
    // complete collection without an explicit check or another certificate.
    bob.endpoint.serve(attempt.device).await;
    bob.start_follow();
}

#[tokio::test(flavor = "multi_thread")]
async fn disconnected_bidder_collects_admission_after_the_manager_stops() {
    use big_cabinet_core::profile::Profile;

    use super::doc_ops::edit_hydrated;
    use super::doc_ops::write_datum;

    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let carol = Site::boot(2, &mesh).await;

    let target: DrawerId = alice
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let notice = InviteNotice {
        title: Some("Project Birch".into()),
        summary: Some("Collected while the issuer is offline".into()),
        extra: [("banner".into(), serde_json::json!({"theme": "birch"}))].into(),
    };
    let issued = alice
        .drawers
        .issue_invite(IssueInvite {
            host: None,
            capability: None,
            drawer: target,
            grant_role: KnownInviteGrantRole::MemberEdit,
            notice: notice.clone(),
            expires_at: None,
            base_url: None,
        })
        .await
        .unwrap();

    // A link holder who never bids can open the link but sees nothing of the target or attempts.
    let carol_opened = carol
        .drawers
        .open_invite(issued.invite_link.as_str())
        .await
        .unwrap();
    assert_eq!(carol_opened.invite_drawer, issued.invite_drawer);
    assert_eq!(carol_opened.invite.notice, notice);

    let bob_bid = bob
        .drawers
        .submit_invite_bid(SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: issued.invite_link.clone(),
            display_name: Some("Bob".into()),
            identity: Some(bob_identity()),
        })
        .await
        .unwrap();
    let submitted = bob.drawers.submitted_bids().await.unwrap();
    assert_eq!(submitted[0].notice, notice);
    until("alice sees bob's bid", || async {
        alice
            .drawers
            .list_invites(target)
            .await
            .map(|listed| {
                listed.invites.iter().any(|invite| {
                    invite.invite_drawer == issued.invite_drawer && invite.pending_bids.len() == 1
                })
            })
            .unwrap_or(false)
    })
    .await;

    // Bob's unbound D'' is offline when Alice commits the admission, so the manager's direct
    // delivery attempt cannot reach him.
    let attempt = bob
        .drawers
        .realms()
        .unbound_realm(bob_bid.offered_group)
        .await
        .unwrap()
        .expect("the pending attempt is durable before admission");
    assert_reserved_bid_does_not_dial(&bob.drawers, attempt.clone()).await;
    let bob_unbound_device = attempt.device;
    bob.endpoint.unserve(bob_unbound_device).await;

    // Before any admission the bidder owes exactly the two demands its persisted attempt
    // justifies: resubmit the bid and collect a grant from the bid destination.
    let owed = owed_demand_ids(&bob.drawers).await;
    assert_eq!(
        owed,
        vec![
            format!("invite-collect:{}:0", bob_bid.offered_group),
            format!("invite-submit:{}", bob_bid.offered_group),
        ]
    );
    assert!(
        owed_demand_ids(&carol.drawers).await.is_empty(),
        "a link holder without a bid owes no dial"
    );

    alice
        .drawers
        .manage_invite(
            target,
            InviteAction::AdmitBid {
                invite_drawer: issued.invite_drawer,
                invite_realm: bob_bid.invite_realm,
                grant_role: None,
            },
        )
        .await
        .unwrap();
    // The manager takes no further action: its follow driver and Dialer stop, while its endpoint
    // keeps serving the target realm device named as the collection contact.
    alice.stop_follow().await;

    // The committed decision alone makes the manager owe delivery to the offered `D''`.
    let owed = owed_demand_ids(&alice.drawers).await;
    assert_eq!(owed.len(), 1, "{owed:?}");
    assert!(
        owed[0].starts_with(&format!(
            "invite-deliver:{}:{}:",
            target, issued.invite_drawer
        )) && owed[0].ends_with(&bob_bid.invite_realm.to_string()),
        "{}",
        owed[0]
    );

    assert_zero_target_invite_edges(&alice, target, issued.invite_drawer).await;
    let listed = alice.drawers.list_invites(target).await.unwrap();
    let admission = listed.invites[0]
        .admissions
        .iter()
        .find(|admission| admission.offered_group == bob_bid.offered_group)
        .expect("the admitted bid is listed");
    let profile_doc = admission
        .profile_doc
        .clone()
        .expect("admission names a profile");
    assert!(
        bob.drawers
            .list_drawers()
            .await
            .unwrap()
            .iter()
            .all(|view| view.drawer != target),
        "the offline bidder cannot bind while unserved"
    );

    interrupt_collection(&alice, &bob, target, &attempt).await;
    until("bob binds the collected admission", || async {
        bob.drawers
            .list_drawers()
            .await
            .unwrap()
            .iter()
            .any(|view| {
                view.drawer == target
                    && view.standing
                        == Standing::Member {
                            level: MemberLevel::Edit,
                        }
            })
    })
    .await;
    // Binding retires the attempt, and with it every demand it justified.
    assert!(
        owed_demand_ids(&bob.drawers).await.is_empty(),
        "a bound participant owes no further invite dial"
    );

    let bob_realm = bob.drawers.realm(target).await.unwrap();
    until("bob receives the placeholder profile", || async {
        read_hydrated(&bob.test.hive, &profile_doc, |doc| {
            read_datum::<Profile>(doc, "main")
        })
        .await
        .unwrap()
        .flatten()
        .is_some()
    })
    .await;
    bob.lists_as_owned(target, &profile_doc).await;
    let profile = read_hydrated(&bob.test.hive, &profile_doc, |doc| {
        read_datum::<Profile>(doc, "main")
    })
    .await
    .unwrap()
    .flatten()
    .unwrap();
    assert_eq!(profile.display_name.as_deref(), Some("Bob"));
    let mut updated = profile;
    updated.display_name = Some("Bob Collected".into());
    edit_hydrated(&bob.test.hive, &profile_doc, bob_realm.device, move |tx| {
        write_datum(tx, "main", &updated)
    })
    .await
    .unwrap();
    let reread = read_hydrated(&bob.test.hive, &profile_doc, |doc| {
        read_datum::<Profile>(doc, "main")
    })
    .await
    .unwrap()
    .flatten()
    .unwrap();
    assert_eq!(reread.display_name.as_deref(), Some("Bob Collected"));

    // Carol's link alone enumerates no attempt, no target drawer and no profile.
    assert_eq!(carol.drawers.collect_pending_admissions().await.unwrap(), 0);
    assert!(
        carol
            .drawers
            .list_drawers()
            .await
            .unwrap()
            .iter()
            .all(|view| view.drawer != target)
    );
    assert!(
        read_hydrated(&carol.test.hive, &profile_doc, |doc| {
            read_datum::<Profile>(doc, "main")
        })
        .await
        .unwrap()
        .flatten()
        .is_none(),
        "a link holder without a bid learns nothing about the target profile"
    );
    for who in carol.test.hive.individuals() {
        assert_eq!(
            carol
                .test
                .hive
                .agent_access_on(Identifier::from(who), node_of(&alice, target).await)
                .await,
            None,
            "the link reader holds no target drawer standing"
        );
    }

    carol.shutdown().await;
    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invite_shows_only_the_stated_notice_and_a_member_can_read_but_not_change_the_title() {
    use big_cabinet_core::doc::DocsError;
    use big_cabinet_core::text::TITLE;

    use crate::keyline_drawers::titles::DrawerText;
    use crate::keyline_drawers::titles::tests::Docs;

    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let target = alice
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let cipher_meta = &alice
        .drawers
        .open_drawer(target)
        .await
        .unwrap()
        .cipher_meta_doc()
        .unwrap()
        .clone();
    let (alice_docs, bob_docs) = (
        Docs::boot(&alice.drawers).await,
        Docs::boot(&bob.drawers).await,
    );
    let clear_meta = &target.doc();
    let entitle = async |doc, title| {
        alice_docs
            .write(target, doc, &[(TITLE, title)])
            .await
            .unwrap();
    };
    entitle(clear_meta, Some("Project Oak")).await;

    let invite = async |title: Option<&str>, summary: Option<&str>| {
        let notice = InviteNotice {
            title: title.map(Into::into),
            summary: summary.map(Into::into),
            extra: Default::default(),
        };
        let issued = alice
            .drawers
            .issue_invite(IssueInvite {
                host: None,
                capability: None,
                drawer: target,
                grant_role: KnownInviteGrantRole::MemberEdit,
                notice: notice.clone(),
                expires_at: None,
                base_url: None,
            })
            .await
            .unwrap();
        let shown = bob.drawers.open_invite(&issued.invite_link).await.unwrap();
        assert_eq!(shown.invite.notice, notice);
        issued
    };
    invite(None, None).await;
    invite(Some("Join us"), None).await;
    invite(Some("Oak"), Some("Join us")).await;

    // A summary is not permission to publish the member-only title or the descriptor title.
    entitle(cipher_meta, Some("Secret plans")).await;
    let issued = invite(None, Some("Join us")).await;

    let bid = bob
        .drawers
        .submit_invite_bid(SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: issued.invite_link.clone(),
            display_name: None,
            identity: None,
        })
        .await
        .unwrap();
    let listed = bob.drawers.submitted_bids().await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        serde_json::to_value(&listed[0].notice).unwrap(),
        serde_json::json!({"summary": "Join us"})
    );
    until("alice sees bob's bid", || async {
        alice
            .drawers
            .list_invites(target)
            .await
            .unwrap()
            .invites
            .iter()
            .any(|invite| !invite.pending_bids.is_empty())
    })
    .await;
    alice
        .drawers
        .manage_invite(
            target,
            InviteAction::AdmitBid {
                invite_drawer: issued.invite_drawer,
                invite_realm: bid.invite_realm,
                grant_role: None,
            },
        )
        .await
        .unwrap();
    let bob_reads = async |expected: &str| {
        until(&format!("bob reads {expected}"), || async {
            bob.drawers.drawer_text(target).await.unwrap()
                == DrawerText {
                    title: Some(expected.into()),
                    description: None,
                }
        })
        .await;
    };
    bob_reads("Secret plans").await;
    entitle(cipher_meta, None).await;
    bob_reads("Project Oak").await;
    entitle(clear_meta, Some("Project Elm")).await;
    bob_reads("Project Elm").await;

    for doc in [clear_meta, cipher_meta] {
        assert_eq!(
            bob_docs
                .write(target, doc, &[(TITLE, Some("Project Bob"))])
                .await,
            Err(DocsError::Denied)
        );
    }

    alice_docs.stop().await;
    bob_docs.stop().await;
    alice.shutdown().await;
    bob.shutdown().await;
}

/// The bidder's own list says what the bidder can know and no more: it finds the drawer it joined
/// under the ID it was given, and a rejection looks like silence.
#[tokio::test(flavor = "multi_thread")]
async fn a_bidder_lists_what_it_asked_for_and_what_came_of_it() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let target = alice
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let issue = async |title: &str, expires_at| {
        alice
            .drawers
            .issue_invite(IssueInvite {
                host: None,
                capability: None,
                drawer: target,
                grant_role: KnownInviteGrantRole::MemberEdit,
                notice: InviteNotice {
                    title: Some(title.into()),
                    summary: None,
                    extra: Default::default(),
                },
                expires_at,
                base_url: None,
            })
            .await
            .unwrap()
    };
    let ask = async |link: &str| {
        bob.drawers
            .submit_invite_bid(SubmitInviteBid {
                present_profile: false,
                capability: None,
                invite_link: link.to_owned(),
                display_name: None,
                identity: None,
            })
            .await
            .unwrap()
    };
    let decide = async |bid: &SubmittedInviteBid, admit: bool| {
        until("alice sees the bid", || async {
            let listed = alice.drawers.list_invites(target).await.unwrap();
            listed
                .invites
                .iter()
                .flat_map(|invite| &invite.pending_bids)
                .any(|pending| pending.invite_realm == bid.invite_realm)
        })
        .await;
        let (invite_drawer, invite_realm) = (bid.invite_drawer, bid.invite_realm);
        let action = if admit {
            InviteAction::AdmitBid {
                invite_drawer,
                invite_realm,
                grant_role: None,
            }
        } else {
            InviteAction::RejectBid {
                invite_drawer,
                invite_realm,
            }
        };
        alice.drawers.manage_invite(target, action).await.unwrap();
    };
    let state = async |bid: &SubmittedInviteBid| {
        let bids = bob.drawers.submitted_bids().await.unwrap();
        let mut found = bids
            .into_iter()
            .filter(|listed| listed.offered_group == bid.offered_group);
        let listed = found.next().expect("every bid is listed");
        assert!(found.next().is_none());
        assert_eq!(listed.invite_drawer, bid.invite_drawer);
        (listed.notice.title.unwrap(), listed.state)
    };

    let cedar = issue("Cedar", None).await;
    let rejected = ask(&cedar.invite_link).await;
    let admitted = ask(&cedar.invite_link).await;
    assert_eq!(
        state(&admitted).await,
        ("Cedar".into(), SubmittedBidState::Waiting)
    );
    decide(&rejected, false).await;
    decide(&admitted, true).await;
    let joined = SubmittedBidState::Joined { drawer: target };
    until("bob joins", || async { state(&admitted).await.1 == joined }).await;
    let you = bob.drawers.realm(target).await.unwrap().group;
    assert_eq!(you, admitted.offered_group);
    assert_eq!(state(&rejected).await.1, SubmittedBidState::Waiting);

    // a second way into the same drawer changes nothing, and says so
    let birch = issue("Birch", None).await;
    let again = ask(&birch.invite_link).await;
    decide(&again, true).await;
    until("the second admission is dropped", || async {
        state(&again).await.1 == SubmittedBidState::AlreadyHeld { drawer: target }
    })
    .await;
    assert_eq!(state(&admitted).await.1, joined);

    let end = Timestamp::now() + Duration::from_secs(3);
    let expiring = ask(&issue("Elm", Some(end)).await.invite_link).await;
    until("the invite runs out", || async {
        state(&expiring).await == ("Elm".into(), SubmittedBidState::Expired)
    })
    .await;

    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}
