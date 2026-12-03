//! The certificate sequence: a cursor over the set.
//!
//! Every certificate, delegation or revocation, carries a `seq` assigned by the insert that
//! added it (migration 003, [`write`](crate::write)). A reader pages the set in `seq` order with
//! [`SqliteKeyline::certificates_after`] and keeps the last `seq` it saw as its cursor.
//!
//! The laws a cursor leans on:
//!
//! - **A cursor compares, it never counts.** `seq` has gaps: a certificate that was in the set
//!   already keeps its `seq` and wastes the ordinal it was offered again, and a rolled-back
//!   transaction leaves the counter where it was.
//! - **Visible `seq`s are a prefix.** SQLite has one writer, so commit order is `seq` order: a
//!   snapshot holds every `seq` up to some value and none above it. A page is therefore a
//!   contiguous stretch of history, and `seq > cursor` resumes without skipping.
//! - **Nothing is pruned.** No cursor can fall behind a floor.
//!
//! A certificate here is a *hint* that something about its subject changed, not the thing to
//! apply: a consumer recomputes from the set as it stands (ADR 071).

use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use keyhive_crypto::identifier::Identifier;
use keyline::certificate::CertificateId;
use sqlite_rs::QueryExecutor;
use sqlite_rs::SqliteDb;

use crate::error::Error;
use crate::rows;
use crate::sqlite::queries;
use crate::store::SqliteKeyline;

/// What one certificate says changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Touched {
    /// `audience` was given standing over `subject`.
    Delegation {
        subject: Identifier,
        audience: Identifier,
    },
    /// The delegation `revoked` (a [`CertificateId::Delegation`]) was withdrawn. `subject` is the
    /// delegation's, `None` if the set does not hold it (a revocation may arrive first), which
    /// then has nothing to take away.
    Revocation {
        revoked: CertificateId,
        subject: Option<Identifier>,
    },
}

/// One certificate of a page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    pub seq: u64,
    pub id: CertificateId,
    pub touched: Touched,
}

/// A stretch of the set after a cursor, and where the set ended in the snapshot it was read in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    /// At most `limit` entries in `seq` order, all past the cursor, with no entry of the
    /// snapshot between the cursor and the last of them left out.
    pub entries: Vec<Entry>,
    /// The largest `seq` the set could hold in this snapshot: every entry past the cursor and up
    /// to `head` is in `entries` or in a later page. `head` may exceed every stored `seq` (a
    /// wasted ordinal). A page shorter than `limit` has reached it.
    pub head: u64,
}

impl Page {
    /// The position this page covers through, for a read of `limit`: the last entry's `seq` if
    /// the page is full (there may be more past it), else the head it saw (nothing is left
    /// between the last entry and the head). A walk's page is `(cursor, through]`.
    pub fn through(&self, limit: usize) -> u64 {
        match self.entries.last() {
            Some(last) if self.entries.len() == limit => last.seq,
            _ => self.head,
        }
    }
}

/// `seq` and `head` are stored as integers that are never negative.
fn seq_from_sql(seq: i64) -> u64 {
    u64::try_from(seq).expect("a stored seq is not negative")
}

impl<W: Encode + Decode, D: SqliteDb> SqliteKeyline<W, D> {
    /// The certificates with a `seq` past `after`, oldest first, at most `limit`, and the head
    /// of the set in the same snapshot.
    pub async fn certificates_after(&self, after: u64, limit: usize) -> Result<Page, Error> {
        let snapshot = self.snapshot().await?;
        let page = Self::certificates_after_in(&snapshot.tx, after, limit).await?;
        snapshot.finish().await?;
        Ok(page)
    }

    /// [`certificates_after`](Self::certificates_after) through `tx`, a transaction the caller
    /// owns: for a caller that reads a page beside rows of other stores in one snapshot.
    pub async fn certificates_after_in(
        tx: &impl QueryExecutor,
        after: u64,
        limit: usize,
    ) -> Result<Page, Error> {
        // the counter first: a `seq` is never stored before the counter moved past it, so the
        // head read in the same snapshot is no smaller than any entry
        let head = Self::head_in(tx).await?;
        let rows = queries::certificates_after(
            tx,
            i64::try_from(after).expect("a cursor fits a stored seq"),
            i64::try_from(limit).expect("a limit fits an integer"),
        )
        .await?;
        let entries = rows
            .into_iter()
            .map(|row| {
                let id = rows::id_from_sql(row.kind, &row.digest);
                let touched = match (row.subject, row.audience, row.revoke) {
                    (Some(subject), Some(audience), None) => Touched::Delegation {
                        subject: rows::identifier_from_sql(&subject),
                        audience: rows::identifier_from_sql(&audience),
                    },
                    (None, None, Some(revoked)) => Touched::Revocation {
                        revoked: CertificateId::Delegation(rows::digest_from_sql(&revoked)),
                        subject: row
                            .revoked_subject
                            .as_deref()
                            .map(rows::identifier_from_sql),
                    },
                    other => unreachable!("a stored certificate of an impossible shape: {other:?}"),
                };
                Entry {
                    seq: seq_from_sql(row.seq),
                    id,
                    touched,
                }
            })
            .collect();
        Ok(Page { entries, head })
    }

    /// The largest `seq` the set holds or has offered: 0 for an empty set.
    pub async fn head_in(tx: &impl QueryExecutor) -> Result<u64, Error> {
        Ok(seq_from_sql(queries::meta_next_seq(tx).await? - 1))
    }

    /// The largest `seq` of a revocation, 0 if the set holds none.
    pub async fn last_revocation_in(tx: &impl QueryExecutor) -> Result<u64, Error> {
        Ok(seq_from_sql(queries::meta_last_revocation(tx).await?))
    }
}
