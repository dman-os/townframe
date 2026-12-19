//! `GroupPartPolicy`: the verdicts a peer's read of a part gets from the declarations and the
//! Keyline, in the snapshot of the page, and what a refusal leaves a reader (its cursor).

use big_automata::kit::Rng;
use big_automata::part_store::AccessPolicy;
use big_automata::part_store::AuthorizedPage;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::PartStoreServe;
use big_automata::part_store::PartStoreWrite;
use big_automata::part_store::ReadVerdict;
use big_automata::part_store::Verdict;
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use future_form::Sendable;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::delegation::Delegation;
use keyline::power::Power;
use keyline::test_utils::delegation;
use keyline::test_utils::id;
use keyline::test_utils::revocation;
use keyline::test_utils::signed;
use keyline_sqlite::SqliteKeyline;
use sqlite_rs::Database;
use sqlite_rs::SqliteDb;

use super::*;
use crate::executor::suite::file_db;
use crate::scope::group_part;

/// A database with every schema of the hive, a Keyline over it and the part store the policy
/// guards.
struct Rig {
    _dir: tempfile::TempDir,
    db: Database,
    keyline: SqliteKeyline<(), Database>,
    parts: HivePartStore<Database>,
}

impl Rig {
    async fn open() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir.path().join("hive.sqlite")).await;
        let parts = crate::declared::open_parts(
            db.clone(),
            std::sync::Arc::new(web_time::Instant::now),
            Rng::os(),
        )
        .await
        .unwrap();
        Self {
            _dir: dir,
            keyline: SqliteKeyline::new(db.clone()),
            db,
            parts,
        }
    }

    /// `subject` delegates `power` over itself to `to`: the only issuer a bare key has.
    async fn delegate(
        &self,
        subject: Identifier,
        to: Identifier,
        power: Power,
    ) -> Digest<Delegation> {
        let certificate = delegation(subject, to, subject, power);
        let digest = certificate.digest();
        Keyline::<Sendable>::insert(&self.keyline, vec![signed(certificate)])
            .await
            .unwrap();
        digest
    }

    async fn revoke(&self, subject: Identifier, delegation: Digest<Delegation>) {
        Keyline::<Sendable>::insert(&self.keyline, vec![signed(revocation(subject, delegation))])
            .await
            .unwrap();
    }

    async fn declare(&self, principal: Identifier) {
        write(&self.parts, &[principal], Some(PartitionState::Ready)).await;
    }

    async fn declare_as(&self, principal: Identifier, state: PartitionState) {
        write(&self.parts, &[principal], Some(state)).await;
    }

    /// The policy's verdict, in a snapshot of its own.
    async fn verdict(&self, part: &PartKey, who: Identifier) -> Verdict {
        let snapshot = self.db.begin_read().await.unwrap();
        let verdict = GroupPartPolicy::default()
            .verdict(&snapshot, part, &PeerKey::new(&who.to_bytes()))
            .await
            .unwrap();
        Database::end_read(snapshot).await.unwrap();
        verdict
    }

    /// A member of `part`, so a read of it has a row to return.
    async fn publish(&self, part: &PartKey) {
        let mut tx = self.parts.begin().await.unwrap();
        let obj = big_automata_rpc_core::ObjKey::new(b"doc");
        self.parts
            .set_payloads(&mut tx, vec![(obj.clone(), serde_json::json!(1))])
            .await
            .unwrap();
        self.parts
            .add_members(&mut tx, &[(obj, part.clone())])
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    async fn read(&self, part: &PartKey, who: Identifier, after: u64) -> AuthorizedPage {
        let head = PartStoreServe::latest_rev(&self.parts).await.unwrap();
        let mut page = AuthorizedPage::default();
        self.parts
            .read_authorized(
                &PeerKey::new(&who.to_bytes()),
                &LogRoutes {
                    parts: [(part.clone(), Cursor::whole(after))].into(),
                    objects: Default::default(),
                },
                &Cursor::whole(after),
                head,
                Limits {
                    max_entries: std::num::NonZeroUsize::MAX,
                    max_bytes: None,
                },
                &mut page,
            )
            .await
            .unwrap();
        page
    }
}

const READ: Verdict = Verdict::Granted(big_automata::part_store::AccessLevel::Read);

/// The verdict follows the declaration and the Keyline's effective standing: not declared and
/// declared-but-not-ready are `UnknownPart` whatever the standing, standing is `Granted`, none is
/// `Denied`, and a revoked route stops being standing
/// though raw reach still holds it.
#[tokio::test]
async fn verdicts_follow_the_declaration_and_the_effective_standing() {
    let rig = Rig::open().await;
    let (principal, peer, stranger) = (id(10), id(11), id(12));
    let part = group_part(principal);
    let route = rig.delegate(principal, peer, Power::Relay).await;

    assert_eq!(
        rig.verdict(&part, peer).await,
        Verdict::UnknownPart,
        "not declared"
    );
    for state in [PartitionState::Backfilling, PartitionState::Rescanning] {
        // a declaration keeps the state it was first written in
        rig.declare_as(principal, state).await;
        assert_eq!(
            rig.verdict(&part, peer).await,
            Verdict::UnknownPart,
            "{state:?} is not served"
        );
        write(&rig.parts, &[principal], None).await;
    }

    rig.declare(principal).await;
    assert_eq!(
        rig.verdict(&part, peer).await,
        READ,
        "standing, declared, ready"
    );
    assert_eq!(
        rig.verdict(&part, stranger).await,
        Verdict::Denied,
        "no standing"
    );
    assert_eq!(
        rig.verdict(&part, principal).await,
        READ,
        "a principal holds its own part"
    );
    assert_eq!(
        rig.verdict(&PartKey::new(b"not an identifier"), peer).await,
        Verdict::UnknownPart
    );

    rig.revoke(principal, route).await;
    assert!(
        rig.keyline
            .positive_power_in(&rig.db.begin_read().await.unwrap(), principal, peer)
            .await
            .unwrap()
            .is_some(),
        "raw reach still holds the revoked route, so only effective standing denies"
    );
    assert_eq!(rig.verdict(&part, peer).await, Verdict::Denied, "revoked");

    write(&rig.parts, &[principal], None).await;
    assert_eq!(
        rig.verdict(&part, principal).await,
        Verdict::UnknownPart,
        "undeclared"
    );
}

/// A principal that is disputed (a revocation is in its closure) is judged by its live set: the
/// peer whose route was revoked is denied, and the one with a second route is not.
#[tokio::test]
async fn a_disputed_principal_is_judged_by_its_live_set() {
    let rig = Rig::open().await;
    let (principal, revoked, kept) = (id(20), id(21), id(22));
    let part = group_part(principal);
    rig.declare(principal).await;
    let first = rig.delegate(principal, revoked, Power::Read).await;
    rig.delegate(principal, kept, Power::Read).await;
    let second = rig.delegate(principal, kept, Power::Edit).await;
    assert_eq!(rig.verdict(&part, revoked).await, READ);
    assert_eq!(rig.verdict(&part, kept).await, READ);

    rig.revoke(principal, first).await;
    assert_eq!(rig.verdict(&part, revoked).await, Verdict::Denied);
    assert_eq!(
        rig.verdict(&part, kept).await,
        READ,
        "the other routes of a disputed principal stand"
    );
    rig.revoke(principal, second).await;
    assert_eq!(
        rig.verdict(&part, kept).await,
        READ,
        "its Read route still stands"
    );
}

/// A peer refused on a part that is not declared reads nothing and keeps its cursor: the route
/// answers `UnknownPart` and reads no row, and once the part is declared, a read from the same
/// cursor returns the backlog.
#[tokio::test]
async fn a_peer_refused_on_an_undeclared_part_reads_the_backlog_once_it_is_declared() {
    let rig = Rig::open().await;
    let (principal, peer) = (id(30), id(31));
    let part = group_part(principal);
    rig.delegate(principal, peer, Power::Relay).await;
    rig.publish(&part).await;

    let refused = rig.read(&part, peer, 0).await;
    assert_eq!(refused.parts, [ReadVerdict::UnknownPart]);
    assert!(refused.rows.entries.is_empty() && refused.payloads.is_empty());

    rig.declare(principal).await;
    let served = rig.read(&part, peer, 0).await;
    assert_eq!(served.parts, [ReadVerdict::Permitted]);
    assert_eq!(
        served.rows.entries.len(),
        1,
        "the backlog from the kept cursor"
    );
    assert_eq!(served.payloads.len(), 1);
}

/// A declared part exists in the part store from the declaration, with a generation, and one
/// declared again while it is still retiring is dropped by the declaration: the member the old
/// life held is gone with no tombstone for a reader to be told of, and the part is a new
/// generation (the drop by the worker, once the retirement runs, is what `group_parts` tests).
#[tokio::test]
async fn a_part_declared_while_retiring_is_dropped_and_starts_a_new_generation() {
    let rig = Rig::open().await;
    let (principal, peer) = (id(60), id(61));
    let part = group_part(principal);
    rig.delegate(principal, peer, Power::Relay).await;
    let generation = |rig: &Rig| {
        let parts = rig.parts.clone();
        let (part, peer) = (part.clone(), PeerKey::new(&peer.to_bytes()));
        async move {
            let [summary] = parts
                .part_summaries(&peer, &[(part, 0)])
                .await
                .unwrap()
                .try_into()
                .unwrap();
            summary.expect("the part is served").generation
        }
    };

    rig.declare(principal).await;
    let first = generation(&rig).await;
    assert_ne!(
        first,
        big_automata_rpc_core::part::Generation::default(),
        "declaring makes the part exist, with no member yet"
    );
    rig.publish(&part).await;
    assert_eq!(generation(&rig).await, first, "a member does not change it");
    assert_eq!(rig.read(&part, peer, 0).await.rows.entries.len(), 1);

    write(&rig.parts, &[principal], None).await;
    assert_eq!(rig.verdict(&part, peer).await, Verdict::UnknownPart);
    // declared again before the worker dropped anything
    rig.declare(principal).await;
    assert_ne!(generation(&rig).await, first, "a new life");
    let served = rig.read(&part, peer, 0).await;
    assert_eq!(served.parts, [ReadVerdict::Permitted]);
    assert!(
        served.rows.entries.is_empty(),
        "nothing of the old life, tombstones included: {:?}",
        served.rows.entries
    );
}

/// An object route is judged on the object: a peer standing at Relay or above over the document
/// is served its tree object (its rows in the object lane, no declared part holds it), whatever
/// is declared. A peer without standing, one whose route was revoked and an object that is no
/// document's are refused, read nothing and keep their cursor, so a grant later reads the
/// backlog from it.
#[tokio::test]
async fn an_object_route_is_served_to_standing_over_the_document_whatever_is_declared() {
    let rig = Rig::open().await;
    let (document, peer, stranger) = (id(50), id(51), id(52));
    let obj = big_automata_rpc_core::ObjKey::new(&document.to_bytes());
    let route = rig.delegate(document, peer, Power::Relay).await;
    let mut tx = rig.parts.begin().await.unwrap();
    rig.parts
        .set_payloads(
            &mut tx,
            vec![(obj.clone(), serde_json::json!({"heads": []}))],
        )
        .await
        .unwrap();
    rig.parts
        .add_members(
            &mut tx,
            &[(obj.clone(), crate::sedimentree::object_lane_part())],
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let read = |obj: big_automata_rpc_core::ObjKey, who: Identifier| {
        let parts = &rig.parts;
        async move {
            let head = PartStoreServe::latest_rev(parts).await.unwrap();
            let mut page = AuthorizedPage::default();
            parts
                .read_authorized(
                    &PeerKey::new(&who.to_bytes()),
                    &LogRoutes {
                        parts: Default::default(),
                        objects: [(obj, Cursor::whole(0))].into(),
                    },
                    &Cursor::whole(0),
                    head,
                    Limits {
                        max_entries: std::num::NonZeroUsize::MAX,
                        max_bytes: None,
                    },
                    &mut page,
                )
                .await
                .unwrap();
            page
        }
    };

    let served = read(obj.clone(), peer).await;
    assert_eq!(served.objects, [ReadVerdict::Permitted], "standing");
    assert_eq!(served.rows.entries.len(), 1, "its row in the object lane");
    assert_eq!(served.payloads.len(), 1);

    let refused = read(obj.clone(), stranger).await;
    assert_eq!(refused.objects, [ReadVerdict::Denied], "no standing");
    assert!(refused.rows.entries.is_empty() && refused.payloads.is_empty());
    rig.delegate(document, stranger, Power::Relay).await;
    let granted = read(obj.clone(), stranger).await;
    assert_eq!(granted.objects, [ReadVerdict::Permitted]);
    assert_eq!(
        granted.rows.entries.len(),
        1,
        "the backlog from the kept cursor"
    );

    rig.revoke(document, route).await;
    let revoked = read(obj.clone(), peer).await;
    assert_eq!(revoked.objects, [ReadVerdict::Denied], "revoked");
    assert!(revoked.rows.entries.is_empty());

    let not_a_document = big_automata_rpc_core::ObjKey::new(b"frontier/doc");
    assert_eq!(
        read(not_a_document, stranger).await.objects,
        [ReadVerdict::Denied],
        "an object that is no document's is nobody's to read"
    );
}

/// Declaring and undeclaring tell the parked polls over the part, which re-judge: a poll parked
/// on a part that is refused wakes when it is declared, and one on a served part wakes when it is
/// undeclared.
#[tokio::test]
async fn declaring_and_undeclaring_wake_the_polls_over_the_part() {
    use big_automata::long_poll::Linger;
    let rig = Rig::open().await;
    let (principal, peer) = (id(40), id(41));
    let part = group_part(principal);
    rig.delegate(principal, peer, Power::Relay).await;
    let hub = rig.parts.long_poll();
    let park = || {
        let mut interests = Vec::new();
        LogRoutes {
            parts: [(part.clone(), Cursor::whole(0))].into(),
            objects: Default::default(),
        }
        .interests_into(&PeerKey::new(&peer.to_bytes()), &mut interests);
        hub.park(
            &interests,
            0,
            hub.now() + std::time::Duration::from_secs(3600),
            Linger::NONE,
        )
    };
    let parked = park();
    assert!(parked.outcome().is_none());
    rig.declare(principal).await;
    assert!(parked.outcome().is_some(), "declaring woke the poll");
    assert_eq!(
        rig.read(&part, peer, 0).await.parts,
        [ReadVerdict::Permitted]
    );

    let parked = park();
    write(&rig.parts, &[principal], None).await;
    assert!(parked.outcome().is_some(), "undeclaring woke the poll");
    assert_eq!(
        rig.read(&part, peer, 0).await.parts,
        [ReadVerdict::UnknownPart]
    );
}

/// The heads, frontier and access namespaces are local-only: the store refuses every remote's
/// request naming one (a replay read, a summary, a bucket listing, an object read) like an
/// unknown part, before any policy runs, even for a principal with full standing over the
/// document whose frontier it lists. The same rows in the served docs namespace are read, so the
/// refusal is the namespace's and not the peer's.
#[tokio::test]
async fn a_local_only_namespace_is_refused_to_a_remote_with_full_standing() {
    use big_automata::part_store::PartStoreHost;

    let rig = Rig::open().await;
    let (principal, peer) = (id(70), id(71));
    let part = group_part(principal);
    rig.declare(principal).await;
    rig.delegate(principal, peer, Power::Admin).await;
    let who = PeerKey::new(&peer.to_bytes());

    let doc = big_automata_rpc_core::ObjKey::new(&principal.to_bytes());
    for namespace in [&*HIVE_DOCS, &*HIVE_HEADS, &*HIVE_ACCESS, &*HIVE_ARRIVALS] {
        let mut tx = rig.parts.begin().await.unwrap();
        let held = rig.parts.store().ns(namespace);
        held.set_payloads(&mut tx, vec![(doc.clone(), serde_json::json!(1))])
            .await
            .unwrap();
        held.add_members(&mut tx, &[(doc.clone(), part.clone())])
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    for (namespace, served) in [
        (&*HIVE_DOCS, true),
        (&*HIVE_HEADS, false),
        (&*HIVE_ACCESS, false),
        (&*HIVE_ARRIVALS, false),
    ] {
        let remote = rig.parts.store().serve(namespace);
        let head = PartStoreServe::latest_rev(&remote).await.unwrap();
        let mut page = AuthorizedPage::default();
        remote
            .read_authorized(
                &who,
                &LogRoutes {
                    parts: [(part.clone(), Cursor::whole(0))].into(),
                    objects: [(doc.clone(), Cursor::whole(0))].into(),
                },
                &Cursor::whole(0),
                head,
                Limits {
                    max_entries: std::num::NonZeroUsize::MAX,
                    max_bytes: None,
                },
                &mut page,
            )
            .await
            .unwrap();
        let summary = remote
            .part_summaries(&who, &[(part.clone(), 0)])
            .await
            .unwrap()
            .remove(0);
        let buckets = remote
            .bucket_list(&who, &part, big_automata_rpc_core::BuckId::ROOT, 1, 0, 16)
            .await
            .unwrap();
        let objects = remote
            .readable_obj_states(&who, std::slice::from_ref(&doc))
            .await
            .unwrap()
            .remove(0);
        assert_eq!(
            page.parts == [ReadVerdict::Permitted],
            served,
            "{namespace}: replay"
        );
        assert_eq!(page.rows.entries.is_empty(), !served, "{namespace}: rows");
        assert_eq!(page.payloads.is_empty(), !served, "{namespace}: payloads");
        assert_eq!(summary.is_some(), served, "{namespace}: summary");
        assert_eq!(buckets.is_some(), served, "{namespace}: buckets");
        assert_eq!(objects.is_some(), served, "{namespace}: object read");
        if !served {
            assert_eq!(page.parts, [ReadVerdict::UnknownPart], "{namespace}");
        }
    }
}

/// Grants every part to one principal and nothing else: a policy of another type than the hive's,
/// which reads nothing of the store.
struct OnlyFor(PeerKey);

impl<X: ?Sized + Sync> AccessPolicy<X> for OnlyFor {
    async fn verdict(&self, _: &X, _: &PartKey, principal: &PeerKey) -> Res<Verdict> {
        Ok(if *principal == self.0 {
            Verdict::Granted(big_automata::part_store::AccessLevel::Read)
        } else {
            Verdict::Denied
        })
    }

    async fn object_verdict(
        &self,
        _: &X,
        _: &big_automata_rpc_core::ObjKey,
        _: &PeerKey,
    ) -> Res<Verdict> {
        Ok(Verdict::Denied)
    }
}

/// An individual's serving view of the store ([`BigHive`'s `ServingNode::part_store`] makes one)
/// replaces the policy of [`HIVE_DOCS`] and of no other namespace: the registered policy lists
/// every row of a part it grants, the individual's endpoint lists only documents it serves (the
/// row of a key that is no document's goes), while a namespace added after open keeps its own
/// policy, and the principal it judges, under the view and under the store alike.
#[tokio::test]
async fn an_individuals_serving_view_overrides_hive_docs_only() {
    use big_automata::part_store::PartStoreHost;

    let rig = Rig::open().await;
    let (principal, peer, me, stranger) = (id(80), id(81), id(82), id(83));
    let part = group_part(principal);
    rig.declare(principal).await;
    rig.delegate(principal, peer, Power::Admin).await;
    rig.publish(&part).await;
    let who = PeerKey::new(&peer.to_bytes());

    let late = Namespace::literal("org.townframe.hive.test.late");
    let added = rig
        .parts
        .store()
        .add_namespace(late.clone(), Holding::served(OnlyFor(who.clone())))
        .await
        .unwrap();
    let mut tx = rig.parts.begin().await.unwrap();
    let obj = big_automata_rpc_core::ObjKey::new(b"doc");
    added
        .set_payloads(&mut tx, vec![(obj.clone(), serde_json::json!(2))])
        .await
        .unwrap();
    added
        .add_members(&mut tx, &[(obj, part.clone())])
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let store = rig.parts.store().clone();
    let view = store.with_policy_for(&HIVE_DOCS, GroupPartPolicy::serving(me));
    let read = async |host: &big_automata_sqlite::SqlitePartStore<Database>,
                      namespace: &Namespace,
                      reader: &PeerKey| {
        let remote = host.serve(namespace);
        let head = PartStoreServe::latest_rev(&remote).await.unwrap();
        let mut page = AuthorizedPage::default();
        remote
            .read_authorized(
                reader,
                &LogRoutes {
                    parts: [(part.clone(), Cursor::whole(0))].into(),
                    objects: Default::default(),
                },
                &Cursor::whole(0),
                head,
                Limits {
                    max_entries: std::num::NonZeroUsize::MAX,
                    max_bytes: None,
                },
                &mut page,
            )
            .await
            .unwrap();
        page
    };

    // hive.docs: the same grant, a different listing.
    let registered = read(&store, &HIVE_DOCS, &who).await;
    assert_eq!(registered.parts, [ReadVerdict::Permitted]);
    assert_eq!(
        registered.rows.entries.len(),
        1,
        "the hive's own policy lists every row"
    );
    let overridden = read(&view, &HIVE_DOCS, &who).await;
    assert_eq!(overridden.parts, [ReadVerdict::Permitted]);
    assert!(
        overridden.rows.entries.is_empty(),
        "the endpoint lists the row of a key that is no document's nowhere"
    );

    // The late namespace: its own policy under both, whoever serves.
    let stranger = PeerKey::new(&stranger.to_bytes());
    for host in [&store, &view] {
        let granted = read(host, &late, &who).await;
        assert_eq!(granted.parts, [ReadVerdict::Permitted]);
        assert_eq!(granted.rows.entries.len(), 1);
        assert_eq!(
            read(host, &late, &stranger).await.parts,
            [ReadVerdict::Denied]
        );
    }
}
