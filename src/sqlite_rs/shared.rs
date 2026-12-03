//! A write transaction that stores which normally open their own can be pointed at, for the
//! length of one operation.
//!
//! # The problem it solves
//!
//! A caller that drives a library which writes to storage as a side effect of its own calls
//! (keyhive inserting Keyline certificates while it runs a membership change) cannot name its
//! transaction to that library: the library holds a store handle and calls it. The caller still
//! needs those writes to commit, or roll back, together with the rows it writes itself. A
//! [`SharedTx`] is the way through. The caller makes one, gives a clone to each store handle the
//! library holds (`routed` on the store), and then:
//!
//! 1. [`open`](SharedTx::open)s a write transaction it owns. From now on every call of a routed
//!    handle runs inside it, writes and reads alike, so a read sees the rows an earlier call of the
//!    same operation wrote. This holds on a backend whose snapshot cannot be opened while the
//!    writer is held ([`SqliteDb::supports_concurrent_readers`] is false), where a routed read that
//!    opened its own snapshot would wait for the writer it is running under.
//! 2. runs the library call.
//! 3. [`close`](SharedTx::close)s it, getting the transaction back to commit or roll back.
//!
//! While no transaction is open a routed handle behaves as an unrouted one: each call is its own
//! snapshot or write transaction.
//!
//! # Scope
//!
//! Only handles that were given the `SharedTx` are routed. A clone of the store taken before
//! routing, such as the handle that serves peers, keeps reading committed snapshots and never
//! sees the open transaction's rows, which are not yet durable.
//!
//! # Ownership
//!
//! The transaction is shared as an `Arc` for the length of each call. [`close`](SharedTx::close)
//! takes it back by value, so it panics if a call still holds it: a call that was dropped while it
//! ran has released its share by then, and one that is still running at `close` means the caller
//! closed a transaction in the middle of an operation, which is a bug.

use std::sync::Arc;
use std::sync::Mutex;

use crate::IntoParams;
use crate::QueryExecutor;
use crate::ResultSet;
use crate::SqlResult;
use crate::SqliteDb;

/// The slot a routed store handle looks in for the transaction it runs under. See the
/// [module docs](self).
pub struct SharedTx<W> {
    slot: Arc<Mutex<Option<Arc<W>>>>,
}

impl<W> Clone for SharedTx<W> {
    fn clone(&self) -> Self {
        Self {
            slot: Arc::clone(&self.slot),
        }
    }
}

impl<W> Default for SharedTx<W> {
    fn default() -> Self {
        Self {
            slot: Arc::default(),
        }
    }
}

impl<W> SharedTx<W> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Route every handle that holds this slot through `tx`.
    ///
    /// # Panics
    ///
    /// If a transaction is already open: there is one writer, so a second open is a bug.
    pub fn open(&self, tx: W) {
        let mut slot = self
            .slot
            .lock()
            .expect("the slot is never held across a panic");
        assert!(slot.is_none(), "a shared transaction is already open");
        *slot = Some(Arc::new(tx));
    }

    /// Stop routing and take the transaction back, to commit or roll it back.
    ///
    /// # Panics
    ///
    /// If none is open, or a call of a routed handle still holds it.
    pub fn close(&self) -> W {
        let tx = self
            .slot
            .lock()
            .expect("the slot is never held across a panic")
            .take()
            .expect("a shared transaction is open");
        match Arc::try_unwrap(tx) {
            Ok(tx) => tx,
            Err(_) => panic!("a shared transaction was closed while a routed call still ran"),
        }
    }

    /// The open transaction, for the length of one call.
    pub fn current(&self) -> Option<Arc<W>> {
        self.slot
            .lock()
            .expect("the slot is never held across a panic")
            .clone()
    }

    /// Whether a transaction is open.
    pub fn is_open(&self) -> bool {
        self.slot
            .lock()
            .expect("the slot is never held across a panic")
            .is_some()
    }
}

impl<W: Send + Sync + 'static> SharedTx<W> {
    /// What a routed store reads through: the open transaction, or a new snapshot of `db` if none
    /// is open.
    pub async fn reader<D: SqliteDb<Write = W>>(&self, db: &D) -> SqlResult<Reader<D>> {
        match self.current() {
            Some(tx) => Ok(Reader::Shared(tx)),
            None => Reader::snapshot(db).await,
        }
    }
}

/// Where one read runs: a snapshot of its own, or the shared transaction.
pub enum Reader<D: SqliteDb> {
    Snapshot(D::Read),
    Shared(Arc<D::Write>),
}

impl<D: SqliteDb> Reader<D> {
    pub async fn snapshot(db: &D) -> SqlResult<Self> {
        Ok(Self::Snapshot(db.begin_read().await?))
    }

    /// Finish the read: a snapshot is released, the shared transaction is left open.
    pub async fn end(self) -> SqlResult<()> {
        match self {
            Self::Snapshot(tx) => D::end_read(tx).await,
            Self::Shared(_) => Ok(()),
        }
    }
}

impl<D: SqliteDb> QueryExecutor for Reader<D> {
    async fn query(&self, sql: &str, params: impl IntoParams) -> SqlResult<ResultSet> {
        match self {
            Self::Snapshot(tx) => tx.query(sql, params).await,
            Self::Shared(tx) => tx.query(sql, params).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slot_hands_out_its_transaction_and_takes_it_back() {
        let slot = SharedTx::<u32>::new();
        let other = slot.clone();
        assert!(!slot.is_open() && slot.current().is_none());

        slot.open(7);
        assert!(other.is_open(), "clones share the slot");
        assert_eq!(*other.current().expect("open"), 7);
        assert_eq!(slot.close(), 7);
        assert!(other.current().is_none());
    }

    #[test]
    #[should_panic(expected = "already open")]
    fn there_is_one_transaction_at_a_time() {
        let slot = SharedTx::<u32>::new();
        slot.open(1);
        slot.open(2);
    }

    #[test]
    #[should_panic(expected = "still ran")]
    fn a_transaction_cannot_be_taken_back_while_a_call_holds_it() {
        let slot = SharedTx::<u32>::new();
        slot.open(1);
        let call = slot.current();
        let _closed = slot.close();
        drop(call);
    }
}
