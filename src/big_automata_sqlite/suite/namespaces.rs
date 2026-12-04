//! The namespace laws over SQLite, and what the database adds: the namespace table across a
//! reopen, and the peer cursors being a namespace's own.

use big_automata::driver::PeerCursors;
use big_automata::part_store::AccessLevel;
use big_automata::part_store::Holding;
use big_automata::part_store::PartStoreRead;
use big_automata::part_store::PartStoreServe;
use big_automata::part_store::PartStoreWrite;
use big_automata::part_store::laws;
use big_automata::part_store::laws::NAMESPACE;
use big_automata::part_store::laws::OTHER_NAMESPACE;
use big_automata::sync::PeerCursor;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::part::Generation;
use futures::executor::block_on;
use sqlite_rs::Database;

use super::RUNTIME;
use super::Store;
use crate::interlude::*;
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
                    Holding::Served(SqliteAccessRows::new(NAMESPACE.clone())),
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
        let open = async |namespaces: Vec<(Namespace, Holding<SqliteAccessRows>)>| {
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
                Holding::Served(SqliteAccessRows::new(name.clone())),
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
        let (peer, part) = (PeerKey::new(&[1]), PartKey::new(&[2]));
        let rng = super::rng();
        let at = |rev| PeerCursor {
            generation: Generation::from_random_bytes(rng.bytes()),
            rev,
        };
        let (first, second) = (at(4), at(9));
        one.write(&peer, "main", &[(part.clone(), first)]).await?;
        assert_eq!(
            two.read(&peer, "main", std::slice::from_ref(&part)).await?,
            vec![None],
            "a cursor of one namespace is read in another"
        );
        two.write(&peer, "main", &[(part.clone(), second)]).await?;
        assert_eq!(
            one.read(&peer, "main", std::slice::from_ref(&part)).await?,
            vec![Some(first)]
        );
        assert_eq!(
            two.read(&peer, "main", std::slice::from_ref(&part)).await?,
            vec![Some(second)]
        );
        Ok(())
    })
}
