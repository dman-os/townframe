//! The part store laws and the differential against the oracle, over SQLite; then what SQLite
//! adds: crashes and reopening, the peer cursor contract, query plans, planted bugs.

use std::sync::LazyLock;

use big_automata::kit::Clock;
use big_automata::part_store::AccessLevel;
use big_automata::part_store::laws::Backend;
use big_automata::part_store::laws::GrantStore;
use big_automata::part_store::laws::LogStreams;
use big_automata::part_store::laws::{self};
use big_automata::rev::laws::{self as stream_laws};
use futures::executor::block_on;
use proptest::prelude::*;
use sqlite_rs::Database;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteDb;
use sqlite_rs::SqliteRuntime;

use crate::interlude::*;
use crate::*;

mod bench;
mod crash;
mod cursors;
mod invariants;
mod okv;
mod plans;
mod stress;

pub(crate) type Store = SqlitePartStore<Database>;

/// The stock policy's grants, written the way a law writes them: in the store's transactions.
impl<D: SqliteDb> GrantStore for SqlitePartStore<D> {
    async fn grant_access(
        &self,
        tx: &mut SqlitePartTx<D>,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> Res<()> {
        self.policy().grant(tx, grants).await
    }

    async fn revoke_access(
        &self,
        tx: &mut SqlitePartTx<D>,
        revokes: &[(PartKey, PeerKey)],
    ) -> Res<()> {
        self.policy().revoke(tx, revokes).await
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

/// A new, empty store on its own ephemeral database file.
pub(crate) async fn fresh() -> Res<Store> {
    let db = RUNTIME.ephemeral(MIGRATIONS)?;
    Store::open(db, clock(), rng(), SqliteAccessRows).await
}

#[derive(Clone)]
pub(crate) struct Sqlite;

#[async_trait]
impl Backend for Sqlite {
    type Store = Store;

    async fn open(&self) -> Res<Store> {
        fresh().await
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

macro_rules! store_laws {
    ($($law:ident),+ $(,)?) => {$(
        #[test]
        fn $law() -> Res<()> {
            block_on(laws::$law(&Sqlite))
        }
    )+};
}

store_laws!(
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
    type Store = SqlitePartStore<Database, laws::MapPolicy>;

    async fn open(&self, policy: laws::MapPolicy) -> Res<Self::Store> {
        let db = RUNTIME.ephemeral(MIGRATIONS)?;
        SqlitePartStore::open(db, clock(), rng(), policy).await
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

#[test]
#[should_panic(expected = "live member")]
fn dropping_the_payload_of_a_member_is_a_caller_bug() {
    block_on(laws::dropping_the_payload_of_a_member_is_a_caller_bug(
        &Sqlite,
    ))
    .unwrap();
}

#[test]
fn log_stream_commit_during_replay() -> Res<()> {
    block_on(stream_laws::stream_commit_during_replay(&LogStreams::new(
        Sqlite,
    )))
}

#[test]
fn log_stream_overwrite_of_unread_key() -> Res<()> {
    block_on(stream_laws::stream_overwrite_of_unread_key(
        &LogStreams::new(Sqlite),
    ))
}

#[test]
fn log_stream_commit_during_read() -> Res<()> {
    block_on(stream_laws::stream_commit_during_read(&LogStreams::new(
        Sqlite,
    )))
}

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
    fn differential(ops in laws::part_ops()) {
        block_on(laws::differential(&Sqlite, ops))
            .map_err(|err| TestCaseError::fail(format!("{err:?}")))?;
    }

    #[test]
    fn log_stream_follows(script in stream_laws::stream_scripts()) {
        block_on(stream_laws::stream_follows(&LogStreams::new(Sqlite), script))
            .map_err(|err| TestCaseError::fail(format!("{err:?}")))?;
    }
}
