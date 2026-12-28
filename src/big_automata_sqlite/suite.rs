//! The part store laws and the differential against the oracle, over SQLite; then what SQLite
//! adds: crashes and reopening, the peer cursor contract, query plans, planted bugs.

use std::sync::Arc;
use std::sync::LazyLock;

use big_automata::kit::Clock;
use big_automata::part_store::AccessLevel;
use big_automata::part_store::Holding;
use big_automata::part_store::laws::Backend;
use big_automata::part_store::laws::GrantStore;
use big_automata::part_store::laws::LogStreams;
use big_automata::part_store::laws::{self};
use big_automata::rev::laws::{self as stream_laws};
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use futures::executor::block_on;
use proptest::prelude::*;
use sqlite_rs::Database;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteDb;
use sqlite_rs::SqliteRuntime;
use utils_rs::default;
use utils_rs::prelude::Res;
use utils_rs::prelude::async_trait;
use utils_rs::prelude::futures;

use crate::*;

mod bench;
mod crash;
mod cursors;
mod invariants;
mod namespaces;
mod okv;
mod plans;
mod stress;

/// The store of the tests that need one namespace: a handle on [`laws::NAMESPACE`] of a store that
/// also holds [`laws::OTHER_NAMESPACE`] (see [`open_on`]).
pub(crate) type Store = NamespacedStore<Database>;

/// The stock policy's grants, written the way a law writes them: in the store's transactions.
impl<D: SqliteDb> GrantStore for NamespacedStore<D> {
    async fn grant_access(
        &self,
        tx: &mut SqlitePartTx<D>,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> Res<()> {
        self.policy::<SqliteAccessRows>()
            .expect("a served namespace has its policy")
            .grant(tx, grants)
            .await
    }

    async fn revoke_access(
        &self,
        tx: &mut SqlitePartTx<D>,
        revokes: &[(PartKey, PeerKey)],
    ) -> Res<()> {
        self.policy::<SqliteAccessRows>()
            .expect("a served namespace has its policy")
            .revoke(tx, revokes)
            .await
    }
}

pub(crate) static RUNTIME: LazyLock<SqliteRuntime> = LazyLock::new(|| {
    SqliteRuntime::new(RuntimeConfig {
        workers: 2,
        ..default()
    })
});

/// The wall clock, as an embedder injects it.
pub(crate) fn clock() -> Clock {
    Arc::new(web_time::Instant::now)
}

pub(crate) fn rng() -> big_automata::kit::Rng {
    big_automata::kit::Rng::os()
}

/// A store over `db` holding [`laws::NAMESPACE`] and [`laws::OTHER_NAMESPACE`], both served under
/// their stock access rows, on the wall clock.
pub(crate) async fn open_store(db: Database) -> Res<SqlitePartStore<Database>> {
    open_store_on(db, clock()).await
}

/// [`open_store`] on `clock`.
pub(crate) async fn open_store_on(db: Database, clock: Clock) -> Res<SqlitePartStore<Database>> {
    SqlitePartStore::open(
        db,
        clock,
        rng(),
        [laws::NAMESPACE.clone(), laws::OTHER_NAMESPACE.clone()]
            .into_iter()
            .map(|name| {
                let rows = SqliteAccessRows::new(name.clone());
                (name, Holding::served(rows))
            }),
    )
    .await
}

/// The handle on `namespace` of a store over `db` ([`open_store`]).
pub(crate) async fn open_on(db: Database, namespace: &Namespace) -> Res<Store> {
    Ok(open_store(db).await?.ns(namespace))
}

/// A new, empty store on its own ephemeral database file, as a handle on `namespace`.
pub(crate) async fn fresh_on(namespace: &Namespace) -> Res<Store> {
    open_on(RUNTIME.ephemeral(MIGRATIONS)?, namespace).await
}

/// A new, empty store on its own ephemeral database file, as a handle on [`laws::NAMESPACE`].
pub(crate) async fn fresh() -> Res<Store> {
    fresh_on(&laws::NAMESPACE).await
}

/// The store laws' backend: a store of two namespaces, on one of them.
#[derive(Clone)]
pub(crate) struct Sqlite(pub(crate) Namespace);

#[async_trait]
impl Backend for Sqlite {
    type Store = Store;

    async fn open(&self) -> Res<Store> {
        fresh_on(&self.0).await
    }

    async fn begin(&self, store: &Store) -> Res<SqlitePartTx<Database>> {
        store.begin().await
    }

    async fn commit(&self, tx: SqlitePartTx<Database>) -> Res<()> {
        tx.commit().await?;
        Ok(())
    }

    async fn rollback(&self, tx: SqlitePartTx<Database>) -> Res<()> {
        tx.rollback().await
    }
}

/// The store laws, once on each of the two namespaces of a store that holds both: a law that passes
/// on both, with the other present and untouched, is the first half of namespace isolation (the
/// second half is in `namespaces`).
macro_rules! store_laws {
    ($module:ident on $namespace:expr; $($law:ident),+ $(,)?) => {
        mod $module {
            use super::*;

            $(
                #[test]
                fn $law() -> Res<()> {
                    block_on(laws::$law(&Sqlite($namespace.clone())))
                }
            )+
        }
    };
}

macro_rules! both_namespaces {
    ($($law:ident),+ $(,)?) => {
        store_laws!(first_namespace on laws::NAMESPACE; $($law),+);
        store_laws!(second_namespace on laws::OTHER_NAMESPACE; $($law),+);
    };
}

both_namespaces!(
    replay_reconstructs_membership,
    collapse_and_tombstones,
    pending_goes_live_once,
    authorization_follows_current_access,
    revocation_hides_every_row_of_the_part,
    revocation_mid_stream_hides_the_unread_rows,
    object_routes_follow_the_readable_parts,
    revocation_hides_the_parts_buckets,
    an_empty_window_reads_verdicts_only,
    a_since_past_every_row_reads_nothing_changed,
    authorized_reads_carry_their_payloads,
    grant_returns_the_backlog,
    removals_reach_every_route_above_its_bound,
    a_payload_with_no_canonical_form_is_refused,
    dirty_count_counts_log_rows,
    writes_are_atomic,
    unchanged_writes_stamp_nothing,
    a_dropped_payload_is_gone,
    removing_then_dropping_in_one_transaction_is_valid,
    a_partless_object_is_listed_until_its_payload_is_dropped,
    dropping_is_atomic_with_its_transaction,
    a_dropped_part_is_gone,
    a_revision_ten_times_the_page_pages_out_and_converges,
    a_part_made_again_is_a_new_generation,
    a_regrant_after_a_drop_makes_the_part_known_again,
    a_read_names_the_generation_of_each_part_it_reads,
    a_client_of_the_old_generation_ends_with_the_new_membership,
    a_remint_gives_every_part_a_new_generation,
    leaf_pages_are_the_longest_prefix_within_the_byte_budget,
    grants_stamp_no_row_and_wake_polls_when_they_commit,
);

/// A store over a fixed table of verdicts, for the policy laws.
#[derive(Clone)]
struct SqlitePolicy;

#[async_trait]
impl laws::PolicyBackend for SqlitePolicy {
    type Store = NamespacedStore<Database>;

    async fn open(&self, policy: laws::MapPolicy) -> Res<Self::Store> {
        let db = RUNTIME.ephemeral(MIGRATIONS)?;
        Ok(SqlitePartStore::open(
            db,
            clock(),
            rng(),
            [
                (laws::NAMESPACE.clone(), Holding::served(policy)),
                (laws::OTHER_NAMESPACE.clone(), Holding::LocalOnly),
            ],
        )
        .await?
        .ns(&laws::NAMESPACE))
    }

    async fn begin(&self, store: &Self::Store) -> Res<SqlitePartTx<Database>> {
        store.begin().await
    }

    async fn commit(&self, tx: SqlitePartTx<Database>) -> Res<()> {
        tx.commit().await?;
        Ok(())
    }
}

#[test]
fn a_policy_decides_every_serving_path() -> Res<()> {
    block_on(laws::a_policy_decides_every_serving_path(&SqlitePolicy))
}

#[test]
fn an_object_grant_serves_its_route_outside_every_granted_part() -> Res<()> {
    block_on(laws::an_object_grant_serves_its_route_outside_every_granted_part(&SqlitePolicy))
}

#[test]
fn a_refused_route_keeps_its_cursor_and_reads_the_backlog_once_granted() -> Res<()> {
    block_on(
        laws::a_refused_route_keeps_its_cursor_and_reads_the_backlog_once_granted(&SqlitePolicy),
    )
}

#[test]
fn policy_changed_wakes_a_parked_session_that_rejudges() -> Res<()> {
    block_on(laws::policy_changed_wakes_a_parked_session_that_rejudges(
        &SqlitePolicy,
    ))
}

macro_rules! stream_laws_on {
    ($module:ident, $namespace:expr) => {
        mod $module {
            use super::*;

            #[test]
            #[should_panic(expected = "live member")]
            fn dropping_the_payload_of_a_member_is_a_caller_bug() {
                block_on(laws::dropping_the_payload_of_a_member_is_a_caller_bug(
                    &Sqlite($namespace.clone()),
                ))
                .unwrap();
            }

            #[test]
            fn log_stream_commit_during_replay() -> Res<()> {
                block_on(stream_laws::stream_commit_during_replay(&LogStreams::new(
                    Sqlite($namespace.clone()),
                )))
            }

            #[test]
            fn log_stream_overwrite_of_unread_key() -> Res<()> {
                block_on(stream_laws::stream_overwrite_of_unread_key(
                    &LogStreams::new(Sqlite($namespace.clone())),
                ))
            }

            #[test]
            fn log_stream_commit_during_read() -> Res<()> {
                block_on(stream_laws::stream_commit_during_read(&LogStreams::new(
                    Sqlite($namespace.clone()),
                )))
            }
        }
    };
}

stream_laws_on!(first_namespace_streams, laws::NAMESPACE);
stream_laws_on!(second_namespace_streams, laws::OTHER_NAMESPACE);

/// Each case opens a database and checks the store against the oracle after every commit, so
/// the default is smaller than proptest's; `PROPTEST_CASES` overrides it.
pub(crate) fn config() -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|cases| cases.parse().ok())
        .unwrap_or(32);
    ProptestConfig {
        cases,
        ..ProptestConfig::default()
    }
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn differential(ops in laws::part_ops(), second in proptest::bool::ANY) {
        let namespace = if second { laws::OTHER_NAMESPACE.clone() } else { laws::NAMESPACE.clone() };
        block_on(laws::differential(&Sqlite(namespace), ops))
            .map_err(|err| TestCaseError::fail(format!("{err:?}")))?;
    }

    #[test]
    fn log_stream_follows(script in stream_laws::stream_scripts()) {
        block_on(stream_laws::stream_follows(
            &LogStreams::new(Sqlite(laws::NAMESPACE.clone())),
            script,
        ))
            .map_err(|err| TestCaseError::fail(format!("{err:?}")))?;
    }
}
