//! Tests running the shared store law suites against the in-memory reference stores, plus a
//! compile-time check that `!Send` implementations satisfy the traits.

use std::rc::Rc;

use futures::executor::block_on;

use super::laws::*;
use super::memory::*;
use super::*;

#[test]
fn memory_log_store_obeys_all_laws() {
    let store = MemoryLogStore::new();
    block_on(assert_log_store_laws(&store));
}

#[test]
fn memory_snap_store_obeys_all_laws() {
    let store = MemorySnapStore::new();
    block_on(assert_snap_store_laws(&store));
}

#[test]
fn memory_materialized_store_and_rebuild_obey_all_laws() {
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let live = MemoryMaterializedStore::new();
    let rebuilt = MemoryMaterializedStore::new();
    block_on(assert_materialized_and_rebuild_laws(
        &log, &snap, &live, &rebuilt,
    ));
}

#[test]
fn not_send_store_impl_works_without_shims() {
    struct LocalLog {
        _not_send: Rc<()>,
        inner: MemoryLogStore,
    }

    impl LogStore for LocalLog {
        async fn open(&self, partition_incarnation: u64) -> Result<LogHeader, LogError> {
            let _marker = Rc::clone(&self._not_send);
            self.inner.open(partition_incarnation).await
        }

        async fn append(
            &self,
            partition_incarnation: u64,
            authority_epoch: u64,
            expected_lsn: Lsn,
            entry_bytes: Vec<u8>,
        ) -> Result<Lsn, LogError> {
            let _marker = Rc::clone(&self._not_send);
            self.inner
                .append(
                    partition_incarnation,
                    authority_epoch,
                    expected_lsn,
                    entry_bytes,
                )
                .await
        }

        async fn read_range(
            &self,
            partition_incarnation: u64,
            from_lsn: Lsn,
            limit: usize,
        ) -> Result<LogPage, LogError> {
            let _marker = Rc::clone(&self._not_send);
            self.inner
                .read_range(partition_incarnation, from_lsn, limit)
                .await
        }

        async fn trim_through(
            &self,
            partition_incarnation: u64,
            authority_epoch: u64,
            archived_lsn: Lsn,
            page_size: usize,
        ) -> Result<TrimProgress, LogError> {
            let _marker = Rc::clone(&self._not_send);
            self.inner
                .trim_through(
                    partition_incarnation,
                    authority_epoch,
                    archived_lsn,
                    page_size,
                )
                .await
        }
    }

    let local = LocalLog {
        _not_send: Rc::new(()),
        inner: MemoryLogStore::new(),
    };
    block_on(assert_log_store_laws(&local));
}
