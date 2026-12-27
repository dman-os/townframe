//! The policy contract: a store asks its [`AccessPolicy`] for every verdict, in the snapshot it
//! reads, and a change of policy is told to the polls it concerns.
//!
//! The laws of the stock policy (`grant`, `revoke`) run through [`Backend`] with the rest of the
//! laws. These run over [`PolicyBackend`]: a store built over a [`MapPolicy`], a fixed table of
//! verdicts that reads nothing of the store, so that what the store serves can only come from
//! what the policy said.

use std::time::Duration;

use super::*;
use crate::long_poll::Linger;
use crate::long_poll::Outcome;
use crate::part_store::AccessPolicy;
use crate::part_store::LogInterest;
use crate::part_store::PolicyChange;
use crate::part_store::Verdict;

/// A settable table of verdicts, `Denied` for any `(part, principal)` not set. It reads nothing
/// of the store, so it fits every store's snapshot type. Clones share the table.
#[derive(Clone, Default)]
pub struct MapPolicy {
    verdicts: Arc<std::sync::Mutex<BTreeMap<(PartKey, PeerKey), Verdict>>>,
    objects: Arc<std::sync::Mutex<BTreeMap<(ObjKey, PeerKey), Verdict>>>,
}

impl MapPolicy {
    /// Change the verdict on an object itself ([`AccessPolicy::object_verdict`]); `Denied` for
    /// any `(object, principal)` not set. Told to no poll either.
    pub fn set_object(&self, obj: ObjKey, principal: PeerKey, verdict: Verdict) {
        self.objects
            .lock()
            .expect("never held across a panic")
            .insert((obj, principal), verdict);
    }

    /// Change a verdict. It is not told to any poll: that is the store's
    /// [`policy_changed`](PartStoreServe::policy_changed), as an embedder's is.
    pub fn set(&self, part: PartKey, principal: PeerKey, verdict: Verdict) {
        self.verdicts
            .lock()
            .expect("never held across a panic")
            .insert((part, principal), verdict);
    }
}

impl<Tx: ?Sized> AccessPolicy<Tx> for MapPolicy {
    fn verdict(
        &self,
        _tx: &Tx,
        part: &PartKey,
        principal: &PeerKey,
    ) -> impl Future<Output = Res<Verdict>> + Send {
        let verdict = self
            .verdicts
            .lock()
            .expect("never held across a panic")
            .get(&(part.clone(), principal.clone()))
            .copied()
            .unwrap_or(Verdict::Denied);
        std::future::ready(Ok(verdict))
    }

    fn object_verdict(
        &self,
        _tx: &Tx,
        obj: &ObjKey,
        principal: &PeerKey,
    ) -> impl Future<Output = Res<Verdict>> + Send {
        let verdict = self
            .objects
            .lock()
            .expect("never held across a panic")
            .get(&(obj.clone(), principal.clone()))
            .copied()
            .unwrap_or(Verdict::Denied);
        std::future::ready(Ok(verdict))
    }
}

/// What a backend supplies to run the policy laws: a store over the policy it is handed.
#[async_trait]
pub trait PolicyBackend: Clone + Send + Sync + 'static {
    type Store: PartStoreWrite<Tx: Send>
        + PartStoreServe
        + RevSource<Key = LogKey, Value = LogEntry, Selector = LogSelector>
        + Clone
        + Send
        + Sync
        + 'static;

    /// A new, empty store asking `policy`.
    async fn open(&self, policy: MapPolicy) -> Res<Self::Store>;
    async fn begin(&self, store: &Self::Store) -> Res<<Self::Store as PartStoreWrite>::Tx>;
    async fn commit(&self, tx: <Self::Store as PartStoreWrite>::Tx) -> Res<()>;
}

/// Part 0 holds objects 0 and 1, part 1 holds objects 1 and 2, part 2 is known and empty. The
/// head is rev 2 (two commits, so a cursor can sit between).
async fn fill<B: PolicyBackend>(backend: &B, store: &B::Store) -> Res<()> {
    let mut tx = backend.begin(store).await?;
    store
        .set_payloads(
            &mut tx,
            (0..3).map(|index| (obj(index), payload(1))).collect(),
        )
        .await?;
    store
        .add_members(&mut tx, &[(obj(0), part(0)), (obj(1), part(0))])
        .await?;
    store.ensure_parts(&mut tx, &[part(2)]).await?;
    backend.commit(tx).await?;
    let mut tx = backend.begin(store).await?;
    store
        .add_members(&mut tx, &[(obj(1), part(1)), (obj(2), part(1))])
        .await?;
    backend.commit(tx).await
}

fn all_routes() -> LogRoutes {
    LogRoutes {
        parts: (0..3)
            .map(|index| (part(index), Cursor::whole(0)))
            .collect(),
        objects: (0..3).map(|index| (obj(index), Cursor::whole(0))).collect(),
    }
}

async fn read<S: PartStoreServe>(
    store: &S,
    who: &PeerKey,
    routes: &LogRoutes,
) -> Res<AuthorizedPage> {
    let mut page = AuthorizedPage::default();
    let head = PartStoreServe::latest_rev(store).await?;
    store
        .read_authorized(
            who,
            routes,
            &Cursor::whole(0),
            head,
            limits(usize::MAX, None),
            &mut page,
        )
        .await?;
    Ok(page)
}

/// Every serving path asks the policy, and only the policy: a part it grants is served, one it
/// denies and one it does not know read nothing (and answer alike wherever the answer goes on
/// the wire, `None`), whatever the store holds. An object route is permitted by a live member of
/// a granted part and carries its rows in granted parts only. Verdicts are per principal.
pub async fn a_policy_decides_every_serving_path<B: PolicyBackend>(backend: &B) -> Res<()> {
    let policy = MapPolicy::default();
    let store = backend.open(policy.clone()).await?;
    fill(backend, &store).await?;
    let me = principal(0);
    policy.set(part(0), me.clone(), Verdict::Granted(AccessLevel::Read));
    policy.set(part(2), me.clone(), Verdict::UnknownPart);
    // Part 1 stays denied (the policy's default), and another principal is granted part 1.
    policy.set(part(1), principal(1), Verdict::Granted(AccessLevel::Admin));

    let page = read(&store, &me, &all_routes()).await?;
    assert_eq!(
        page.parts,
        vec![
            ReadVerdict::Permitted,
            ReadVerdict::Denied,
            ReadVerdict::UnknownPart
        ]
    );
    assert_eq!(
        page.objects,
        vec![
            ReadVerdict::Permitted,
            ReadVerdict::Permitted,
            ReadVerdict::Denied
        ],
        "object 1 lives in a granted part, object 2 only in a denied one"
    );
    assert_eq!(
        row_parts(&page.rows),
        [part(0)].into(),
        "rows of part 0 only"
    );
    assert_eq!(
        page.payloads
            .iter()
            .map(|(obj, _)| obj.clone())
            .collect::<Vec<_>>(),
        [obj(0), obj(1)]
    );

    let asked = (0..3).map(|index| (part(index), 0)).collect::<Vec<_>>();
    let summaries = store.part_summaries(&me, &asked).await?;
    assert_eq!(
        summaries.iter().map(Option::is_some).collect::<Vec<_>>(),
        [true, false, false]
    );
    for (index, granted) in [(0, true), (1, false), (2, false)] {
        assert_eq!(
            store
                .bucket_list(
                    &me,
                    &part(index),
                    BuckId::ROOT,
                    BuckId::MAX_LEVEL,
                    0,
                    usize::MAX
                )
                .await?
                .is_some(),
            granted,
            "bucket list of part {index}"
        );
        assert_eq!(
            store
                .bucket_leaves(
                    &me,
                    &part(index),
                    &[(BuckId::ROOT, None)],
                    0,
                    usize::MAX,
                    usize::MAX
                )
                .await?
                .is_some(),
            granted,
            "bucket leaves of part {index}"
        );
    }
    let objs = (0..3).map(obj).collect::<Vec<_>>();
    let states = store.readable_obj_states(&me, &objs).await?;
    assert_eq!(
        states
            .iter()
            .map(|state| state.as_ref().map(|state| state.parts.clone()))
            .collect::<Vec<_>>(),
        [Some([part(0)].into()), Some([part(0)].into()), None],
        "content is readable only through a granted part, and names only those"
    );

    // Another principal's verdicts are its own.
    let other = read(&store, &principal(1), &all_routes()).await?;
    assert_eq!(
        other.parts,
        vec![
            ReadVerdict::Denied,
            ReadVerdict::Permitted,
            ReadVerdict::Denied
        ]
    );
    let nobody = read(&store, &principal(2), &all_routes()).await?;
    assert!(nobody.rows.entries.is_empty() && nobody.payloads.is_empty());
    Ok(())
}

/// An object the policy grants on its own is served through an object route whatever parts hold
/// it: permitted with no granted part (object 2 lives only in a denied part), carrying its rows in
/// every part it has one in (object 1 is in two), readable as content (naming granted parts only,
/// so none here), and permitted with no row at all when no part holds it (object 3). A grant is
/// the principal's own and the policy's to take back, and an object the policy does not grant
/// stays on the parts that hold it.
pub async fn an_object_grant_serves_its_route_outside_every_granted_part<B: PolicyBackend>(
    backend: &B,
) -> Res<()> {
    let policy = MapPolicy::default();
    let store = backend.open(policy.clone()).await?;
    fill(backend, &store).await?;
    // object 3 has content and is in no part
    let mut tx = backend.begin(&store).await?;
    store
        .set_payloads(&mut tx, vec![(obj(3), payload(1))])
        .await?;
    backend.commit(tx).await?;
    let me = principal(0);
    let routes = LogRoutes {
        parts: default(),
        objects: (0..4).map(|index| (obj(index), Cursor::whole(0))).collect(),
    };
    let objs = (0..4).map(obj).collect::<Vec<_>>();

    let page = read(&store, &me, &routes).await?;
    assert_eq!(page.objects, vec![ReadVerdict::Denied; 4]);
    assert!(page.rows.entries.is_empty() && page.payloads.is_empty());

    policy.set_object(obj(2), me.clone(), Verdict::Granted(AccessLevel::Read));
    policy.set_object(obj(3), me.clone(), Verdict::Granted(AccessLevel::Read));
    let page = read(&store, &me, &routes).await?;
    assert_eq!(
        page.objects,
        vec![
            ReadVerdict::Denied,
            ReadVerdict::Denied,
            ReadVerdict::Permitted,
            ReadVerdict::Permitted
        ]
    );
    assert_eq!(
        row_parts(&page.rows),
        [part(1)].into(),
        "object 2's row is carried though part 1 is not granted; object 3 has none"
    );
    assert_eq!(
        page.payloads
            .iter()
            .map(|(obj, _)| obj.clone())
            .collect::<Vec<_>>(),
        [obj(2)]
    );
    let states = store.readable_obj_states(&me, &objs).await?;
    assert_eq!(
        states
            .iter()
            .map(|state| state.as_ref().map(|state| state.parts.clone()))
            .collect::<Vec<_>>(),
        [None, None, Some(default()), Some(default())],
        "granted objects are readable, and name the granted parts only"
    );

    // an object in two parts carries its rows in both
    policy.set_object(obj(1), me.clone(), Verdict::Granted(AccessLevel::Read));
    let page = read(&store, &me, &routes).await?;
    assert_eq!(row_parts(&page.rows), [part(0), part(1)].into());

    // the grant is the principal's own
    let other = read(&store, &principal(1), &routes).await?;
    assert_eq!(other.objects, vec![ReadVerdict::Denied; 4]);
    assert!(other.rows.entries.is_empty() && other.payloads.is_empty());

    // taken back, the object is left to its parts
    for index in 1..4 {
        policy.set_object(obj(index), me.clone(), Verdict::Denied);
    }
    policy.set(part(0), me.clone(), Verdict::Granted(AccessLevel::Read));
    let page = read(&store, &me, &routes).await?;
    assert_eq!(
        page.objects,
        vec![
            ReadVerdict::Permitted,
            ReadVerdict::Permitted,
            ReadVerdict::Denied,
            ReadVerdict::Denied
        ]
    );
    assert_eq!(row_parts(&page.rows), [part(0)].into());
    Ok(())
}

/// A route the policy refuses reads nothing, so its reader's cursor stays where it was, and once
/// the policy grants it, reading from that cursor returns the whole backlog past it: the rows an
/// unauthorized read of the route returns, removals and all. A refusal from a policy that does
/// not know the part is no different.
pub async fn a_refused_route_keeps_its_cursor_and_reads_the_backlog_once_granted<
    B: PolicyBackend,
>(
    backend: &B,
) -> Res<()> {
    let policy = MapPolicy::default();
    let store = backend.open(policy.clone()).await?;
    fill(backend, &store).await?;
    let mut tx = backend.begin(&store).await?;
    store.remove_members(&mut tx, &[(obj(2), part(1))]).await?;
    backend.commit(tx).await?;
    let head = PartStoreServe::latest_rev(&store).await?;
    let me = principal(0);
    let routes = LogRoutes {
        parts: [(part(1), Cursor::whole(0))].into(),
        objects: default(),
    };
    for refusal in [Verdict::Denied, Verdict::UnknownPart] {
        policy.set(part(1), me.clone(), refusal);
        let refused = read(&store, &me, &routes).await?;
        assert_eq!(refused.parts, vec![ReadVerdict::from(refusal)]);
        assert!(refused.rows.entries.is_empty() && refused.payloads.is_empty());
    }
    policy.set(part(1), me.clone(), Verdict::Granted(AccessLevel::Read));
    let backlog = read(&store, &me, &routes).await?;
    assert_eq!(backlog.parts, vec![ReadVerdict::Permitted]);
    let mut expected = Page::default();
    store
        .read(
            &LogSelector::Routes(routes),
            &Cursor::whole(0),
            head,
            limits(usize::MAX, None),
            &mut expected,
        )
        .await?;
    assert_eq!(backlog.rows, expected);
    assert_eq!(
        backlog.rows.entries.len(),
        2,
        "the member and the removal, from the cursor the refusal kept"
    );
    Ok(())
}

/// [`PartStoreServe::policy_changed`] wakes the parked polls it concerns and no others: a
/// principal's change the polls of that principal, a part's change the polls with a route over
/// it, `Any` every poll. The woken poll re-judges and is served.
pub async fn policy_changed_wakes_a_parked_session_that_rejudges<B: PolicyBackend>(
    backend: &B,
) -> Res<()> {
    let policy = MapPolicy::default();
    let store = backend.open(policy.clone()).await?;
    fill(backend, &store).await?;
    let (me, other) = (principal(0), principal(1));
    let routes = LogRoutes {
        parts: [(part(0), Cursor::whole(0))].into(),
        objects: default(),
    };
    let head = PartStoreServe::latest_rev(&store).await?;
    let hub = store.long_poll();
    let park = |who: &PeerKey| {
        let mut interests = Vec::new();
        routes.interests_into(who, &mut interests);
        hub.park(
            &interests,
            head,
            hub.now() + Duration::from_secs(3600),
            Linger::NONE,
        )
    };

    let refused = read(&store, &me, &routes).await?;
    assert_eq!(refused.parts, vec![ReadVerdict::Denied]);
    let parked = park(&me);
    assert!(parked.outcome().is_none());
    policy.set(part(0), me.clone(), Verdict::Granted(AccessLevel::Read));
    // Nothing is told yet: the policy's change alone moves no poll.
    assert!(parked.outcome().is_none(), "a poll woke without being told");

    store.policy_changed(PolicyChange::Principals(vec![other.clone()]));
    store.policy_changed(PolicyChange::Parts(vec![part(1)]));
    assert!(
        parked.outcome().is_none(),
        "another principal's, and another part's, change woke the poll"
    );
    store.policy_changed(PolicyChange::Principals(vec![me.clone()]));
    assert!(
        matches!(parked.outcome(), Some(Outcome::Ready { .. })),
        "the principal's change did not wake the poll"
    );
    let served = read(&store, &me, &routes).await?;
    assert_eq!(
        served.parts,
        vec![ReadVerdict::Permitted],
        "re-judged, served"
    );
    assert_eq!(served.rows.entries.len(), 2);

    // A part's change, and `Any`, wake it too; a poll on part 0 is not woken by part 1's.
    let by_part = park(&me);
    store.policy_changed(PolicyChange::Parts(vec![part(1)]));
    assert!(by_part.outcome().is_none());
    store.policy_changed(PolicyChange::Parts(vec![part(0)]));
    assert!(matches!(by_part.outcome(), Some(Outcome::Ready { .. })));
    let by_any = park(&me);
    store.policy_changed(PolicyChange::Any);
    assert!(matches!(by_any.outcome(), Some(Outcome::Ready { .. })));
    Ok(())
}

/// What the stock policy's writes are, from the log's and the polls' side: a grant or a
/// revocation stamps no rev, moves no watch and no member interest, adds no row to the log, and
/// wakes the polls of its principal once it commits; a rolled-back one wakes nobody; one that
/// changes nothing wakes nobody.
pub async fn grants_stamp_no_row_and_wake_polls_when_they_commit<B: Backend>(
    backend: &B,
) -> Res<()> {
    let mut harness = Harness::open(backend).await?;
    harness.commit(vec![set(&[(0, 1)]), add(&[(0, 0)])]).await?;
    let head = harness.oracle.latest_rev();
    let me = principal(0);
    let routes = LogRoutes {
        parts: [(part(0), Cursor::whole(0))].into(),
        objects: [(obj(0), Cursor::whole(0))].into(),
    };
    let hub = harness.store.long_poll();
    let park = |who: &PeerKey| {
        let mut interests = Vec::new();
        routes.interests_into(who, &mut interests);
        hub.park(
            &interests,
            head,
            hub.now() + Duration::from_secs(3600),
            Linger::NONE,
        )
    };
    let woken = |waiting: &crate::long_poll::Waiting<LogInterest>| waiting.outcome().is_some();

    // Staged: the policy's write is no one's news before it commits.
    let mut tx = harness.backend.begin(&harness.store).await?;
    stage(&harness.store, &mut tx, grant(&[(0, 0)])).await?;
    let parked = park(&me);
    let bystander = park(&principal(1));
    assert!(!woken(&parked), "a staged grant woke a poll");
    harness.backend.rollback(tx).await?;
    assert!(!woken(&parked), "a rolled-back grant woke a poll");

    let mut tx = harness.backend.begin(&harness.store).await?;
    stage(&harness.store, &mut tx, grant(&[(0, 0)])).await?;
    harness.backend.commit(tx).await?;
    assert_eq!(harness.oracle.commit(vec![grant(&[(0, 0)])]), None);
    assert!(
        woken(&parked),
        "the committed grant did not wake its principal's poll"
    );
    assert!(!woken(&bystander), "another principal's poll woke");
    assert_eq!(
        RevSource::latest_rev(&harness.store).await?,
        head,
        "a grant stamped a rev"
    );
    harness.check_revs().await?;
    harness.check().await?;

    // Nothing changed, nothing told: the same grant again, a revocation of nobody.
    let parked = park(&me);
    harness
        .commit(vec![grant(&[(0, 0)]), revoke(&[(0, 1)])])
        .await?;
    assert!(!woken(&parked), "a write that changed nothing woke a poll");
    harness.commit(vec![revoke(&[(0, 0)])]).await?;
    assert!(
        woken(&parked),
        "the revocation did not wake its principal's poll"
    );
    let page = harness
        .read(&LogSelector::All, 0, head, limits(usize::MAX, None))
        .await?;
    assert_eq!(page.entries.len(), 1, "the log holds the membership alone");
    Ok(())
}
