//! The namespace laws over SQLite, and what the database adds: the namespace table across a
//! reopen, and the peer cursors being a namespace's own.

use std::num::NonZeroUsize;

use big_automata::driver::PeerCursors;
use big_automata::part_store::AccessLevel;
use big_automata::part_store::Holding;
use big_automata::part_store::LogSelector;
use big_automata::part_store::PartStoreHost;
use big_automata::part_store::PartStoreRead;
use big_automata::part_store::PartStoreServe;
use big_automata::part_store::PartStoreWrite;
use big_automata::part_store::SharedPolicy;
use big_automata::part_store::laws;
use big_automata::part_store::laws::NAMESPACE;
use big_automata::part_store::laws::OTHER_NAMESPACE;
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_automata::sync::PeerCursor;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::part::Generation;
use futures::executor::block_on;
use sqlite_rs::Database;
use utils_rs::prelude::Res;
use utils_rs::prelude::async_trait;
use utils_rs::prelude::eyre;
use utils_rs::prelude::futures;

use super::RUNTIME;
use super::Store;
use crate::*;

#[derive(Clone)]
struct SqliteNamespaces;

#[async_trait]
impl laws::NamespaceBackend for SqliteNamespaces {
    type Store = Store;
    type Host = SqlitePartStore<Database>;

    async fn open(&self) -> Res<laws::Held<Self>> {
        let host = super::open_store(RUNTIME.ephemeral(MIGRATIONS)?).await?;
        Ok(laws::Held {
            a: host.ns(&NAMESPACE),
            b: host.ns(&OTHER_NAMESPACE),
            host,
        })
    }

    async fn open_local_only(&self) -> Res<laws::Held<Self>> {
        let host = SqlitePartStore::open(
            RUNTIME.ephemeral(MIGRATIONS)?,
            super::clock(),
            super::rng(),
            [
                (
                    NAMESPACE.clone(),
                    Holding::served(SqliteAccessRows::new(NAMESPACE.clone())),
                ),
                (OTHER_NAMESPACE.clone(), Holding::LocalOnly),
            ],
        )
        .await?;
        Ok(laws::Held {
            a: host.ns(&NAMESPACE),
            b: host.ns(&OTHER_NAMESPACE),
            host,
        })
    }

    async fn begin(&self, store: &Store) -> Res<SqlitePartTx<Database>> {
        store.begin().await
    }

    async fn commit(&self, tx: SqlitePartTx<Database>) -> Res<()> {
        tx.commit().await?;
        Ok(())
    }

    async fn grant_in(
        &self,
        tx: &mut SqlitePartTx<Database>,
        namespace: &Namespace,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> Res<()> {
        SqliteAccessRows::new(namespace.clone())
            .grant(tx, grants)
            .await
    }
}

#[test]
fn a_namespace_is_blind_to_its_neighbour() -> Res<()> {
    block_on(laws::a_namespace_is_blind_to_its_neighbour(
        &SqliteNamespaces,
    ))
}

#[test]
fn gc_of_one_namespace_never_drops_the_others_objects() -> Res<()> {
    block_on(laws::gc_of_one_namespace_never_drops_the_others_objects(
        &SqliteNamespaces,
    ))
}

#[test]
fn a_remint_in_one_namespace_leaves_the_others_generations() -> Res<()> {
    block_on(laws::a_remint_in_one_namespace_leaves_the_others_generations(&SqliteNamespaces))
}

#[test]
fn a_write_in_one_namespace_wakes_none_of_the_others_waiters() -> Res<()> {
    block_on(laws::a_write_in_one_namespace_wakes_none_of_the_others_waiters(&SqliteNamespaces))
}

#[test]
fn one_transaction_commits_two_namespaces_at_one_rev() -> Res<()> {
    block_on(laws::one_transaction_commits_two_namespaces_at_one_rev(
        &SqliteNamespaces,
    ))
}

#[test]
fn a_local_only_namespace_refuses_every_remote_read() -> Res<()> {
    block_on(laws::a_local_only_namespace_refuses_every_remote_read(
        &SqliteNamespaces,
    ))
}

#[test]
fn an_unknown_namespace_is_refused_like_an_unknown_part() -> Res<()> {
    block_on(laws::an_unknown_namespace_is_refused_like_an_unknown_part(
        &SqliteNamespaces,
    ))
}

/// A file reopened holds each namespace's rows under that namespace: the namespace table maps the
/// same names to the same ids, a namespace opened later takes a new id, and one rev counter
/// continues across them. A namespace reopened with another `served` takes the new one.
#[test]
fn namespaces_survive_reopening() -> Res<()> {
    block_on(async {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("parts.sqlite");
        let open = async |namespaces: Vec<(
            Namespace,
            Holding<SharedPolicy<<Database as sqlite_rs::SqliteDb>::Read>>,
        )>| {
            SqlitePartStore::open(
                RUNTIME.database(&path, MIGRATIONS, MIGRATION_TABLE),
                super::clock(),
                super::rng(),
                namespaces,
            )
            .await
        };
        let served = |name: &Namespace| {
            (
                name.clone(),
                Holding::served(SqliteAccessRows::new(name.clone())),
            )
        };
        let (one, two) = (NAMESPACE.clone(), OTHER_NAMESPACE.clone());
        let store = open(vec![served(&one), served(&two)]).await?;
        let ids = (store.ns(&one).namespace_id(), store.ns(&two).namespace_id());
        assert_ne!(ids.0, ids.1);
        for (name, value) in [(&one, 1), (&two, 2)] {
            let handle = store.ns(name);
            let mut tx = store.begin().await?;
            handle
                .set_payloads(&mut tx, vec![(laws::obj(0), laws::payload(value))])
                .await?;
            handle
                .add_members(&mut tx, &[(laws::obj(0), laws::part(0))])
                .await?;
            tx.commit().await?;
        }
        drop(store);

        // Reopened with the namespaces in another order, and a third one.
        let three = Namespace::literal("org.townframe.part.test.three");
        let store = open(vec![served(&two), served(&three), served(&one)]).await?;
        assert_eq!(store.ns(&one).namespace_id(), ids.0);
        assert_eq!(store.ns(&two).namespace_id(), ids.1);
        assert!(![ids.0, ids.1].contains(&store.ns(&three).namespace_id()));
        for (name, value) in [(&one, 1), (&two, 2)] {
            let states = store.ns(name).obj_states(&[laws::obj(0)]).await?;
            let (payload, _) = states[0]
                .as_ref()
                .and_then(|state| state.content.clone())
                .expect("the namespace's object survived");
            assert_eq!(payload, laws::payload(value));
        }
        assert!(
            store
                .ns(&three)
                .obj_states(&[laws::obj(0)])
                .await?
                .iter()
                .all(Option::is_none)
        );
        // One rev counter: the commits above were revs 1 and 2, and this is the next.
        let mut tx = store.begin().await?;
        let handle = store.ns(&three);
        handle
            .set_payloads(&mut tx, vec![(laws::obj(0), laws::payload(3))])
            .await?;
        handle
            .add_members(&mut tx, &[(laws::obj(0), laws::part(0))])
            .await?;
        assert_eq!(tx.commit().await?, Some(3));
        drop(store);

        // `served` is the store's to decide at every open.
        let store = open(vec![(one.clone(), Holding::LocalOnly), served(&two)]).await?;
        let who = laws::principal(0);
        let mut tx = store.begin().await?;
        SqliteAccessRows::new(one.clone())
            .grant(&mut tx, &[(laws::part(0), who.clone(), AccessLevel::Read)])
            .await?;
        tx.commit().await?;
        assert_eq!(
            store
                .ns(&one)
                .part_summaries(&who, &[(laws::part(0), 0)])
                .await?,
            vec![None],
            "a namespace reopened local-only is served"
        );
        Ok(())
    })
}

/// The peer cursors are a namespace's own: the same peer, backend and part in two namespaces are
/// two cursors, and the driver table laws hold on each.
#[test]
fn peer_cursors_are_per_namespace() -> Res<()> {
    block_on(async {
        let host = super::open_store(RUNTIME.ephemeral(MIGRATIONS)?).await?;
        let (one, two) = (
            host.ns(&NAMESPACE).peer_cursors(),
            host.ns(&OTHER_NAMESPACE).peer_cursors(),
        );
        let (local, peer, part) = (PeerKey::new(&[10]), PeerKey::new(&[1]), PartKey::new(&[2]));
        let rng = super::rng();
        let at = |rev| PeerCursor {
            generation: Generation::from_random_bytes(rng.bytes()),
            rev,
        };
        let (first, second) = (at(4), at(9));
        one.write(&local, &peer, "main", &[(part.clone(), first)])
            .await?;
        assert_eq!(
            two.read(&local, &peer, "main", std::slice::from_ref(&part))
                .await?,
            vec![None],
            "a cursor of one namespace is read in another"
        );
        two.write(&local, &peer, "main", &[(part.clone(), second)])
            .await?;
        assert_eq!(
            one.read(&local, &peer, "main", std::slice::from_ref(&part))
                .await?,
            vec![Some(first)]
        );
        assert_eq!(
            two.read(&local, &peer, "main", std::slice::from_ref(&part))
                .await?,
            vec![Some(second)]
        );
        Ok(())
    })
}

/// Writes `part` with one member object in `handle`'s namespace through `tx`.
async fn write_one(handle: &Store, tx: &mut SqlitePartTx<Database>, value: u8) -> Res<()> {
    handle
        .set_payloads(tx, vec![(laws::obj(0), laws::payload(value))])
        .await?;
    handle
        .add_members(tx, &[(laws::obj(0), laws::part(0))])
        .await
}

/// Whether `who` is served `part(0)` of `handle`'s namespace.
async fn served_part(handle: &Store, who: &PeerKey) -> Res<bool> {
    Ok(handle.part_summaries(who, &[(laws::part(0), 0)]).await?[0].is_some())
}

/// The revs of the rows of `handle`'s namespace's log.
async fn log_revs(handle: &Store) -> Res<Vec<Rev>> {
    let head = RevSource::latest_rev(handle).await?;
    let mut page = Page::default();
    handle
        .read(
            &LogSelector::All,
            &Cursor::whole(0),
            head,
            Limits {
                max_entries: NonZeroUsize::MAX,
                max_bytes: None,
            },
            &mut page,
        )
        .await?;
    Ok(page.entries.into_iter().map(|entry| entry.rev).collect())
}

/// Two served namespaces hold policies of different types, and each judges its own: a principal
/// the stock rows grant in A and the map table does not grant in B is served A's part and not B's
/// (the same key in both), and the other principal the reverse.
#[test]
fn each_served_namespace_is_judged_by_its_own_policy_type() -> Res<()> {
    block_on(async {
        let (one, two) = (NAMESPACE.clone(), OTHER_NAMESPACE.clone());
        let map = laws::MapPolicy::default();
        let store = SqlitePartStore::open(
            RUNTIME.ephemeral(MIGRATIONS)?,
            super::clock(),
            super::rng(),
            [
                (
                    one.clone(),
                    Holding::served(SqliteAccessRows::new(one.clone())),
                ),
                (two.clone(), Holding::served(map.clone())),
            ],
        )
        .await?;
        let (a, b) = (store.ns(&one), store.ns(&two));
        let (rows_principal, map_principal) = (laws::principal(1), laws::principal(2));
        let mut tx = store.begin().await?;
        write_one(&a, &mut tx, 1).await?;
        write_one(&b, &mut tx, 2).await?;
        a.policy::<SqliteAccessRows>()
            .expect("A holds the stock rows")
            .grant(
                &mut tx,
                &[(laws::part(0), rows_principal.clone(), AccessLevel::Read)],
            )
            .await?;
        tx.commit().await?;
        map.set(
            laws::part(0),
            map_principal.clone(),
            big_automata::part_store::Verdict::Granted(AccessLevel::Read),
        );

        assert!(a.policy::<laws::MapPolicy>().is_none());
        assert!(b.policy::<SqliteAccessRows>().is_none());
        assert!(served_part(&a, &rows_principal).await?);
        assert!(!served_part(&b, &rows_principal).await?);
        assert!(!served_part(&a, &map_principal).await?);
        assert!(served_part(&b, &map_principal).await?);
        Ok(())
    })
}

/// A namespace added after the store opened is held from then on: a serving handle asked for it
/// before was a refusing one and the same host answers a serving one after (the service resolves
/// the name on each request), its own policy applies, its rows commit in one transaction with
/// another namespace's, and the registration is idempotent for the same holding.
#[test]
fn a_namespace_added_after_open_is_served_under_its_own_policy() -> Res<()> {
    block_on(async {
        let late = Namespace::literal("org.townframe.part.test.late");
        let host = super::open_store(RUNTIME.ephemeral(MIGRATIONS)?).await?;
        let a = host.ns(&NAMESPACE);
        let who = laws::principal(1);
        assert!(!served_part(&host.serve(&late), &who).await?);

        let map = laws::MapPolicy::default();
        let added = host
            .add_namespace(late.clone(), Holding::served(map.clone()))
            .await?;
        assert_eq!(added.namespace(), &late);
        // The id is the database's, a new one.
        assert_ne!(added.namespace_id(), a.namespace_id());

        let mut tx = host.begin().await?;
        write_one(&a, &mut tx, 1).await?;
        write_one(&added, &mut tx, 2).await?;
        let rev = tx.commit().await?.expect("rows changed");
        assert_eq!(log_revs(&a).await?, [rev]);
        assert_eq!(log_revs(&added).await?, [rev]);

        // Not granted yet: the map is empty, so the late namespace answers its policy's refusal.
        let served = host.serve(&late);
        assert!(!served_part(&served, &who).await?);
        map.set(
            laws::part(0),
            who.clone(),
            big_automata::part_store::Verdict::Granted(AccessLevel::Read),
        );
        assert!(served_part(&host.serve(&late), &who).await?);
        // Another namespace of the store is not served by that policy.
        assert!(!served_part(&host.serve(&NAMESPACE), &who).await?);

        // The same holding again returns the handle on the same namespace, keeping the policy.
        let again = host
            .add_namespace(late.clone(), Holding::served(laws::MapPolicy::default()))
            .await?;
        assert_eq!(again.namespace_id(), added.namespace_id());
        assert!(served_part(&again, &who).await?);
        Ok(())
    })
}

/// Whether a namespace is served is fixed: holding a held name as the other kind is a
/// programming error.
#[test]
#[should_panic(expected = "already held as the other kind")]
fn a_namespace_added_again_with_another_holding_panics() {
    block_on(async {
        let host = super::open_store(RUNTIME.ephemeral(MIGRATIONS)?).await?;
        host.add_namespace(NAMESPACE.clone(), Holding::LocalOnly)
            .await?;
        eyre::Ok(())
    })
    .unwrap();
}

/// A namespace added local-only after open is refused to every remote like one opened so.
#[test]
fn a_local_only_namespace_added_late_refuses_every_remote_read() -> Res<()> {
    block_on(async {
        let late = Namespace::literal("org.townframe.part.test.latelocal");
        let host = super::open_store(RUNTIME.ephemeral(MIGRATIONS)?).await?;
        let added = host.add_namespace(late.clone(), Holding::LocalOnly).await?;
        let mut tx = host.begin().await?;
        write_one(&added, &mut tx, 1).await?;
        SqliteAccessRows::new(late.clone())
            .grant(
                &mut tx,
                &[(laws::part(0), laws::principal(1), AccessLevel::Read)],
            )
            .await?;
        tx.commit().await?;
        assert!(added.policy::<SqliteAccessRows>().is_none());
        assert!(!served_part(&host.serve(&late), &laws::principal(1)).await?);
        Ok(())
    })
}

/// The per-individual serving override replaces the policy of the one namespace it names and of
/// no other: a view overriding `NAMESPACE` with a map judges it by the map while `OTHER_NAMESPACE`
/// keeps its stock rows, and the original store is untouched.
#[test]
fn a_policy_override_replaces_one_namespaces_policy_only() -> Res<()> {
    block_on(async {
        let host = super::open_store(RUNTIME.ephemeral(MIGRATIONS)?).await?;
        let (a, b) = (host.ns(&NAMESPACE), host.ns(&OTHER_NAMESPACE));
        let (via_rows, via_map) = (laws::principal(1), laws::principal(2));
        let mut tx = host.begin().await?;
        write_one(&a, &mut tx, 1).await?;
        write_one(&b, &mut tx, 2).await?;
        for handle in [&a, &b] {
            handle
                .policy::<SqliteAccessRows>()
                .expect("stock rows")
                .grant(
                    &mut tx,
                    &[(laws::part(0), via_rows.clone(), AccessLevel::Read)],
                )
                .await?;
        }
        tx.commit().await?;

        let map = laws::MapPolicy::default();
        map.set(
            laws::part(0),
            via_map.clone(),
            big_automata::part_store::Verdict::Granted(AccessLevel::Read),
        );
        let view = host.with_policy_for(&NAMESPACE, map);
        let (view_a, view_b) = (view.serve(&NAMESPACE), view.serve(&OTHER_NAMESPACE));
        assert!(!served_part(&view_a, &via_rows).await?);
        assert!(served_part(&view_a, &via_map).await?);
        assert!(served_part(&view_b, &via_rows).await?);
        assert!(!served_part(&view_b, &via_map).await?);
        // The store the view was made from is as it was.
        assert!(served_part(&host.serve(&NAMESPACE), &via_rows).await?);
        assert!(!served_part(&host.serve(&NAMESPACE), &via_map).await?);
        // A namespace added through the store is held by the view too, under its own policy.
        let late = Namespace::literal("org.townframe.part.test.lateview");
        let added = host
            .add_namespace(
                late.clone(),
                Holding::served(SqliteAccessRows::new(late.clone())),
            )
            .await?;
        let mut tx = host.begin().await?;
        write_one(&added, &mut tx, 3).await?;
        added
            .policy::<SqliteAccessRows>()
            .expect("stock rows")
            .grant(
                &mut tx,
                &[(laws::part(0), via_rows.clone(), AccessLevel::Read)],
            )
            .await?;
        tx.commit().await?;
        assert!(served_part(&view.serve(&late), &via_rows).await?);
        Ok(())
    })
}
