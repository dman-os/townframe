//! The namespace laws: a namespace is a hard partition of its store.
//!
//! The laws of the rest of [`laws`](super) run on one namespace of a store that holds two (see
//! the backends' own tests), so each passes with a neighbour present and untouched. These are the
//! laws between namespaces: what a write in one may never do to the other, with **the same part
//! and object keys in both** (the case where a leak would be silent), and what a store that does
//! not serve a namespace answers.
//!
//! | Law | Where |
//! | --- | --- |
//! | a write in A is invisible to every read, summary, bucket, log read and authorized read of B, and the same keys in B are other parts and objects | [`a_namespace_is_blind_to_its_neighbour`] |
//! | the part-less objects, and so a pass that drops payloads, are per namespace | [`gc_of_one_namespace_never_drops_the_others_objects`] |
//! | a re-mint of A gives A's parts new generations and leaves B's | [`a_remint_in_one_namespace_leaves_the_others_generations`] |
//! | a poll parked in B, and B's log watch, are not woken by a write in A (and A's are) | [`a_write_in_one_namespace_wakes_none_of_the_others_waiters`] |
//! | one transaction written through two namespaces commits them at one rev | [`one_transaction_commits_two_namespaces_at_one_rev`] |
//! | a local-only namespace refuses every remote read, with grants in place | [`a_local_only_namespace_refuses_every_remote_read`] |
//! | a name the store does not hold is refused exactly like a part it does not know | [`an_unknown_namespace_is_refused_like_an_unknown_part`] |

use std::time::Duration;

use big_automata_rpc_core::BuckId;
use big_automata_rpc_core::Namespace;

use super::*;
use crate::long_poll::Linger;
use crate::long_poll::Outcome;
use crate::part_store::AuthorizedPage;
use crate::part_store::LogRoutes;
use crate::part_store::PartStoreHost;
use crate::part_store::PolicyChange;

/// What a backend supplies to run the namespace laws.
#[async_trait]
pub trait NamespaceBackend: Clone + Send + Sync + 'static {
    type Store: PartStoreWrite<Tx: Send>
        + GrantStore
        + PartStoreRead
        + PartStoreServe
        + RevSource<Key = LogKey, Value = LogEntry, Selector = LogSelector>
        + Clone
        + Send
        + Sync
        + 'static;
    type Host: PartStoreHost<Serve = Self::Store>;

    /// A new, empty store holding [`NAMESPACE`] and [`OTHER_NAMESPACE`], both served under their
    /// stock access rows, with a handle on each.
    async fn open(&self) -> Res<Held<Self>>;
    /// A new, empty store holding [`NAMESPACE`] served and [`OTHER_NAMESPACE`] local-only, with a
    /// handle on each.
    async fn open_local_only(&self) -> Res<Held<Self>>;
    /// A write transaction of the store, which every handle of it writes through.
    async fn begin(&self, store: &Self::Store) -> Res<NsTx<Self>>;
    async fn commit(&self, tx: NsTx<Self>) -> Res<()>;
    /// Stage grants over `namespace` in `tx` through stock access rows made for it, as an embedder
    /// holding the namespace local-only (with no policy of its own) could still write them: the
    /// rows a policy would read, which a local-only namespace must refuse whatever they say.
    async fn grant_in(
        &self,
        tx: &mut NsTx<Self>,
        namespace: &Namespace,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> Res<()>;
}

pub type NsTx<B> = <<B as NamespaceBackend>::Store as PartStoreWrite>::Tx;

/// A store of two namespaces, and the handle on each.
pub struct Held<B: NamespaceBackend> {
    pub host: B::Host,
    /// The handle on [`NAMESPACE`].
    pub a: B::Store,
    /// The handle on [`OTHER_NAMESPACE`].
    pub b: B::Store,
}

async fn commit_all<B: NamespaceBackend>(
    backend: &B,
    store: &B::Store,
    write: impl AsyncFnOnce(&mut NsTx<B>) -> Res<()>,
) -> Res<()> {
    let mut tx = backend.begin(store).await?;
    write(&mut tx).await?;
    backend.commit(tx).await
}

async fn read_all<S: PartStoreServe>(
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

/// The whole log of a namespace, unauthorized, as `(obj, part, live)` rows with their revs.
async fn log_of<S: RevSource<Key = LogKey, Value = LogEntry, Selector = LogSelector>>(
    store: &S,
) -> Res<Vec<(Rev, ObjKey, PartKey, bool)>> {
    let head = RevSource::latest_rev(store).await?;
    if head == 0 {
        return Ok(Vec::new());
    }
    let mut page = Page::default();
    store
        .read(
            &LogSelector::All,
            &Cursor::whole(0),
            head,
            limits(usize::MAX, None),
            &mut page,
        )
        .await?;
    Ok(page
        .entries
        .into_iter()
        .map(|entry| {
            let LogKey::Member { obj, part } = entry.key;
            (entry.rev, obj, part, entry.value.is_some())
        })
        .collect())
}

fn routes_of_the_universe() -> LogRoutes {
    LogRoutes {
        parts: (0..PARTS)
            .map(|index| (part(index), Cursor::whole(0)))
            .collect(),
        objects: (0..OBJS)
            .map(|index| (obj(index), Cursor::whole(0)))
            .collect(),
    }
}

/// A write in A is invisible to every read of B, and the same keys in B are other things.
///
/// A holds objects 0 and 1 (payload 1) in part 0, B nothing: every read of B, local and served
/// (object states, member counts, bucket summaries, listings and leaves, part summaries,
/// readable states, the log and an authorized read of every route), finds nothing, though the
/// keys are the same. Then B writes the same keys with other payloads: each sees its own, and a
/// removal in B leaves A's membership.
pub async fn a_namespace_is_blind_to_its_neighbour<B: NamespaceBackend>(backend: &B) -> Res<()> {
    let Held { a, b, .. } = backend.open().await?;
    let who = principal(0);
    // The principal may read part 0 of both, so what B answers is the store's, not a refusal.
    commit_all(backend, &a, async |tx| {
        a.grant_access(tx, &[(part(0), who.clone(), AccessLevel::Read)])
            .await?;
        b.grant_access(tx, &[(part(0), who.clone(), AccessLevel::Read)])
            .await
    })
    .await?;
    commit_all(backend, &a, async |tx| {
        a.set_payloads(tx, vec![(obj(0), payload(1)), (obj(1), payload(1))])
            .await?;
        a.add_members(tx, &[(obj(0), part(0)), (obj(1), part(0))])
            .await
    })
    .await?;

    // Nothing of A is in B.
    let nothing_in = async |store: &B::Store| -> Res<()> {
        assert_eq!(
            store.obj_states(&[obj(0), obj(1)]).await?,
            vec![None, None],
            "B holds an object of A"
        );
        assert_eq!(store.member_count(&part(0)).await?, 0);
        assert!(
            store
                .bucket_summaries(&part(0), &[BuckId::ROOT])
                .await?
                .iter()
                .all(|summary| summary.len == 0 && summary.live_count == 0),
            "B's part 0 has a bucket entry of A's members"
        );
        assert_eq!(store.partless_objects(usize::MAX, None).await?, vec![]);
        let summary = store
            .part_summaries(&who, &[(part(0), 0)])
            .await?
            .remove(0)
            .expect("the principal reads B's part 0");
        assert_eq!(
            (
                summary.member_count,
                summary.latest_cursor,
                summary.dirty.member_changes
            ),
            (0, 0, 0),
            "B's part 0 summary counts A's rows"
        );
        assert_eq!(
            store.readable_obj_states(&who, &[obj(0), obj(1)]).await?,
            vec![None, None]
        );
        assert_eq!(
            store
                .bucket_list(
                    &who,
                    &part(0),
                    BuckId::ROOT,
                    BuckId::MAX_LEVEL,
                    0,
                    usize::MAX
                )
                .await?,
            Some(vec![]),
            "B lists a bucket of A's"
        );
        let leaves = store
            .bucket_leaves(
                &who,
                &part(0),
                &[(BuckId::ROOT, None)],
                0,
                usize::MAX,
                usize::MAX,
            )
            .await?
            .expect("the principal reads B's part 0");
        assert!(leaves[0].entries.is_empty(), "B lists a leaf of A's");
        assert!(log_of(store).await?.is_empty(), "B's log carries A's rows");
        let page = read_all(store, &who, &routes_of_the_universe()).await?;
        assert!(
            page.rows.entries.is_empty(),
            "an authorized read of B carries A's rows"
        );
        assert!(page.payloads.is_empty());
        Ok(())
    };
    nothing_in(&b).await?;

    // The same keys in B, other payloads: other objects.
    commit_all(backend, &b, async |tx| {
        b.set_payloads(tx, vec![(obj(0), payload(2)), (obj(1), payload(2))])
            .await?;
        b.add_members(tx, &[(obj(0), part(0)), (obj(1), part(0))])
            .await
    })
    .await?;
    for (store, value) in [(&a, 1), (&b, 2)] {
        let states = store.obj_states(&[obj(0), obj(1)]).await?;
        for state in &states {
            let state = state.as_ref().expect("the object is in its namespace");
            assert_eq!(
                state.content.as_ref().map(|(payload, _)| payload),
                Some(&payload(value))
            );
            assert_eq!(state.parts, [part(0)].into());
        }
        assert_eq!(store.member_count(&part(0)).await?, 2);
        let page = read_all(store, &who, &routes_of_the_universe()).await?;
        assert_eq!(page.rows.entries.len(), 2, "one row per member of its own");
        assert!(
            page.payloads.iter().all(|(_, got)| *got == payload(value)),
            "an authorized read carries another namespace's payload: {:?}",
            page.payloads
        );
        assert_eq!(log_of(store).await?.len(), 2);
    }

    // A removal in B leaves A's membership, and B's part-less object is B's alone.
    commit_all(backend, &b, async |tx| {
        b.remove_members(tx, &[(obj(0), part(0))]).await
    })
    .await?;
    assert_eq!(a.member_count(&part(0)).await?, 2);
    assert_eq!(b.member_count(&part(0)).await?, 1);
    assert_eq!(a.partless_objects(usize::MAX, None).await?, vec![]);
    assert_eq!(b.partless_objects(usize::MAX, None).await?, vec![obj(0)]);
    Ok(())
}

/// The part-less objects are per namespace: a pass that lists them and drops their payloads in A
/// never meets B's, even where B holds the same key as a member.
pub async fn gc_of_one_namespace_never_drops_the_others_objects<B: NamespaceBackend>(
    backend: &B,
) -> Res<()> {
    let Held { a, b, .. } = backend.open().await?;
    commit_all(backend, &a, async |tx| {
        for store in [&a, &b] {
            store
                .set_payloads(tx, vec![(obj(0), payload(1)), (obj(1), payload(1))])
                .await?;
        }
        // Object 0 is a member in B and part-less in A; object 1 the other way round.
        a.add_members(tx, &[(obj(1), part(0))]).await?;
        b.add_members(tx, &[(obj(0), part(0))]).await
    })
    .await?;
    assert_eq!(a.partless_objects(usize::MAX, None).await?, vec![obj(0)]);
    assert_eq!(b.partless_objects(usize::MAX, None).await?, vec![obj(1)]);

    // A's pass drops what A lists.
    for gone in a.partless_objects(usize::MAX, None).await? {
        commit_all(backend, &a, async |tx| {
            a.drop_payloads(tx, std::slice::from_ref(&gone)).await
        })
        .await?;
    }
    assert_eq!(
        a.obj_states(&[obj(0)]).await?,
        vec![None],
        "A's pass dropped its object"
    );
    let in_b = b.obj_states(&[obj(0), obj(1)]).await?;
    assert!(
        in_b.iter()
            .all(|state| state.as_ref().is_some_and(|state| state.content.is_some())),
        "A's pass dropped an object of B: {in_b:?}"
    );
    assert_eq!(b.partless_objects(usize::MAX, None).await?, vec![obj(1)]);

    // Dropping the payload of a part-less object of B does not touch A's live member of the key.
    commit_all(backend, &b, async |tx| b.drop_payloads(tx, &[obj(1)]).await).await?;
    let in_a = a
        .obj_states(&[obj(1)])
        .await?
        .remove(0)
        .expect("A still holds it");
    assert!(in_a.content.is_some());
    assert_eq!(in_a.parts, [part(0)].into());
    Ok(())
}

/// A re-mint of A gives A's parts new generations, and B's parts keep theirs, even where they
/// share a key with one of A's.
pub async fn a_remint_in_one_namespace_leaves_the_others_generations<B: NamespaceBackend>(
    backend: &B,
) -> Res<()> {
    let Held { a, b, .. } = backend.open().await?;
    let who = principal(0);
    commit_all(backend, &a, async |tx| {
        for store in [&a, &b] {
            store
                .grant_access(tx, &[(part(0), who.clone(), AccessLevel::Read)])
                .await?;
            store.ensure_parts(tx, &[part(0)]).await?;
        }
        Ok(())
    })
    .await?;
    let generation = async |store: &B::Store| -> Res<_> {
        Ok(store
            .part_summaries(&who, &[(part(0), 0)])
            .await?
            .remove(0)
            .expect("the principal reads the part")
            .generation)
    };
    let (before_a, before_b) = (generation(&a).await?, generation(&b).await?);
    assert_ne!(before_a, before_b, "two lives of a part share a generation");

    a.remint_generations().await?;
    assert_ne!(
        generation(&a).await?,
        before_a,
        "A's part kept its generation"
    );
    assert_eq!(
        generation(&b).await?,
        before_b,
        "A's re-mint moved B's generation"
    );
    b.remint_generations().await?;
    assert_ne!(generation(&b).await?, before_b);
    Ok(())
}

/// A poll parked on a namespace's hub, and its log watch, are woken by that namespace's commits
/// and by nothing another namespace does: not a write, and not a change of its policy.
pub async fn a_write_in_one_namespace_wakes_none_of_the_others_waiters<B: NamespaceBackend>(
    backend: &B,
) -> Res<()> {
    let Held { a, b, .. } = backend.open().await?;
    let who = principal(0);
    let routes = LogRoutes {
        parts: [(part(0), Cursor::whole(0))].into(),
        objects: default(),
    };
    let park = |store: &B::Store| {
        let hub = store.long_poll();
        let mut interests = Vec::new();
        routes.interests_into(&who, &mut interests);
        let head = RevSource::watch(store).latest();
        hub.park(
            &interests,
            head,
            hub.now() + Duration::from_secs(3600),
            Linger::NONE,
        )
    };
    let (parked_a, parked_b) = (park(&a), park(&b));
    let watch_b = RevSource::watch(&b);
    let watched = watch_b.latest();

    // The same part and object keys, so only the namespace tells them apart.
    commit_all(backend, &a, async |tx| {
        a.set_payloads(tx, vec![(obj(0), payload(1))]).await?;
        a.add_members(tx, &[(obj(0), part(0))]).await
    })
    .await?;
    assert!(
        matches!(parked_a.outcome(), Some(Outcome::Ready { .. })),
        "a write in A did not wake A's poll"
    );
    assert!(
        parked_b.outcome().is_none(),
        "a write in A woke a poll parked in B"
    );
    assert_eq!(
        watch_b.latest(),
        watched,
        "a write in A moved B's log watch"
    );

    // A change of A's policy tells A's polls only, whatever the part or principal.
    let parked_b = park(&b);
    a.policy_changed(PolicyChange::Principals(vec![who.clone()]));
    a.policy_changed(PolicyChange::Parts(vec![part(0)]));
    a.policy_changed(PolicyChange::Any);
    assert!(
        parked_b.outcome().is_none(),
        "a change of A's policy woke a poll parked in B"
    );

    // B's own commit does wake it, at the shared rev.
    commit_all(backend, &b, async |tx| {
        b.set_payloads(tx, vec![(obj(0), payload(2))]).await?;
        b.add_members(tx, &[(obj(0), part(0))]).await
    })
    .await?;
    assert!(
        matches!(parked_b.outcome(), Some(Outcome::Ready { .. })),
        "a write in B did not wake B's poll"
    );
    assert!(watch_b.latest() > watched);
    Ok(())
}

/// One transaction written through the handles of two namespaces commits both at one rev, or
/// neither (a rollback), which is what keeps "one commit, one rev" for a write that spans them.
pub async fn one_transaction_commits_two_namespaces_at_one_rev<B: NamespaceBackend>(
    backend: &B,
) -> Res<()> {
    let Held { a, b, .. } = backend.open().await?;
    commit_all(backend, &a, async |tx| {
        a.set_payloads(tx, vec![(obj(0), payload(1))]).await?;
        a.add_members(tx, &[(obj(0), part(0))]).await
    })
    .await?;

    // Written through both handles of one transaction.
    commit_all(backend, &a, async |tx| {
        a.set_payloads(tx, vec![(obj(1), payload(1))]).await?;
        a.add_members(tx, &[(obj(1), part(0))]).await?;
        b.set_payloads(tx, vec![(obj(0), payload(3))]).await?;
        b.add_members(tx, &[(obj(0), part(1))]).await
    })
    .await?;
    let (log_a, log_b) = (log_of(&a).await?, log_of(&b).await?);
    let rev_of_a = log_a
        .iter()
        .find(|(_, o, _, _)| *o == obj(1))
        .expect("A's row")
        .0;
    assert_eq!(log_b.len(), 1);
    assert_eq!(
        log_b[0].0, rev_of_a,
        "the two namespaces committed at two revs"
    );
    assert!(
        log_a
            .iter()
            .any(|(rev, o, _, _)| *o == obj(0) && *rev < rev_of_a),
        "the first commit is an earlier rev"
    );
    // The rev is the store's: both handles see the same latest one.
    assert_eq!(
        RevSource::latest_rev(&a).await?,
        RevSource::latest_rev(&b).await?
    );

    // A transaction that is dropped uncommitted writes neither.
    let before = (log_of(&a).await?, log_of(&b).await?);
    let mut tx = backend.begin(&a).await?;
    a.add_members(&mut tx, &[(obj(0), part(2))]).await?;
    b.add_members(&mut tx, &[(obj(0), part(2))]).await?;
    drop(tx);
    assert_eq!((log_of(&a).await?, log_of(&b).await?), before);
    Ok(())
}

/// A namespace the store holds local-only refuses every remote read: the same refusals as a part
/// the store does not know, whatever grants are written over it, and while a served namespace
/// holding the same content and the same grants answers.
pub async fn a_local_only_namespace_refuses_every_remote_read<B: NamespaceBackend>(
    backend: &B,
) -> Res<()> {
    let Held { host, a, b, .. } = backend.open_local_only().await?;
    let who = principal(0);
    commit_all(backend, &a, async |tx| {
        for store in [&a, &b] {
            store.set_payloads(tx, vec![(obj(0), payload(1))]).await?;
            store.add_members(tx, &[(obj(0), part(0))]).await?;
        }
        // The principal is granted the part in both: through the served namespace's own policy,
        // and, for the local-only one, which has none, through stock access rows written beside it.
        a.grant_access(tx, &[(part(0), who.clone(), AccessLevel::Admin)])
            .await?;
        backend
            .grant_in(
                tx,
                &OTHER_NAMESPACE,
                &[(part(0), who.clone(), AccessLevel::Admin)],
            )
            .await?;
        Ok(())
    })
    .await?;
    let routes = LogRoutes {
        parts: [(part(0), Cursor::whole(0))].into(),
        objects: [(obj(0), Cursor::whole(0))].into(),
    };

    // The served namespace answers.
    let served = read_all(&a, &who, &routes).await?;
    assert_eq!(served.parts, vec![ReadVerdict::Permitted]);
    assert_eq!(served.rows.entries.len(), 1);
    assert!(a.part_summaries(&who, &[(part(0), 0)]).await?[0].is_some());

    // The local-only one refuses everything, as an unknown part is refused, and so does the host's
    // handle on it.
    for local in [b.clone(), host.serve(&OTHER_NAMESPACE)] {
        let page = read_all(&local, &who, &routes).await?;
        assert_eq!(page.parts, vec![ReadVerdict::UnknownPart]);
        assert_eq!(page.objects, vec![ReadVerdict::Denied]);
        assert!(page.rows.entries.is_empty() && page.payloads.is_empty());
        assert_eq!(
            local.part_summaries(&who, &[(part(0), 0)]).await?,
            vec![None]
        );
        assert_eq!(
            local.readable_obj_states(&who, &[obj(0)]).await?,
            vec![None]
        );
        assert_eq!(
            local
                .bucket_list(
                    &who,
                    &part(0),
                    BuckId::ROOT,
                    BuckId::MAX_LEVEL,
                    0,
                    usize::MAX
                )
                .await?,
            None
        );
        assert_eq!(
            local
                .bucket_leaves(
                    &who,
                    &part(0),
                    &[(BuckId::ROOT, None)],
                    0,
                    usize::MAX,
                    usize::MAX
                )
                .await?,
            None
        );
        // Local reads are the owner's, and still work.
        assert_eq!(local.member_count(&part(0)).await?, 1);
        assert_eq!(log_of(&local).await?.len(), 1);
    }
    Ok(())
}

/// A name the store does not hold is refused exactly like a part it does not know: the same page,
/// the same `None`s, and it moves no state. A refusal never confirms what a store holds.
pub async fn an_unknown_namespace_is_refused_like_an_unknown_part<B: NamespaceBackend>(
    backend: &B,
) -> Res<()> {
    let Held { host, a, .. } = backend.open().await?;
    let who = principal(0);
    commit_all(backend, &a, async |tx| {
        a.set_payloads(tx, vec![(obj(0), payload(1))]).await?;
        a.add_members(tx, &[(obj(0), part(0))]).await?;
        a.grant_access(tx, &[(part(0), who.clone(), AccessLevel::Read)])
            .await
    })
    .await?;
    let unknown = host.serve(&Namespace::literal("org.townframe.part.test.unheld"));
    // Part 1 and object 3 are unknown to A, and part 0 and object 0 are not.
    let unknown_routes = LogRoutes {
        parts: [(part(1), Cursor::whole(0))].into(),
        objects: [(obj(3), Cursor::whole(0))].into(),
    };
    assert_eq!(
        read_all(&unknown, &who, &unknown_routes).await?,
        read_all(&a, &who, &unknown_routes).await?,
        "an unknown namespace's refusal differs from an unknown part's"
    );
    let held_routes = LogRoutes {
        parts: [(part(0), Cursor::whole(0))].into(),
        objects: [(obj(0), Cursor::whole(0))].into(),
    };
    let page = read_all(&unknown, &who, &held_routes).await?;
    assert_eq!(page.parts, vec![ReadVerdict::UnknownPart]);
    assert_eq!(page.objects, vec![ReadVerdict::Denied]);
    assert!(page.rows.entries.is_empty() && page.payloads.is_empty());
    assert_eq!(
        unknown
            .part_summaries(&who, &[(part(0), 0), (part(1), 0)])
            .await?,
        a.part_summaries(&who, &[(part(1), 0), (part(1), 0)])
            .await?
    );
    assert_eq!(
        unknown.readable_obj_states(&who, &[obj(0)]).await?,
        vec![None]
    );
    assert_eq!(
        unknown
            .bucket_list(
                &who,
                &part(0),
                BuckId::ROOT,
                BuckId::MAX_LEVEL,
                0,
                usize::MAX
            )
            .await?,
        a.bucket_list(
            &who,
            &part(1),
            BuckId::ROOT,
            BuckId::MAX_LEVEL,
            0,
            usize::MAX
        )
        .await?
    );
    assert_eq!(
        unknown
            .bucket_leaves(
                &who,
                &part(0),
                &[(BuckId::ROOT, None)],
                0,
                usize::MAX,
                usize::MAX
            )
            .await?,
        a.bucket_leaves(
            &who,
            &part(1),
            &[(BuckId::ROOT, None)],
            0,
            usize::MAX,
            usize::MAX
        )
        .await?
    );
    // Asking a store about a name it does not hold wrote and woke nothing.
    assert_eq!(
        PartStoreServe::latest_rev(&unknown).await?,
        PartStoreServe::latest_rev(&a).await?
    );
    Ok(())
}
