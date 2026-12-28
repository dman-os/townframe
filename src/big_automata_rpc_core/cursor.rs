//! A position in a revisioned log's `(rev, key)` order, and the log row key of the part store.
//!
//! A page of a log is hard-capped, so a revision bigger than a page spans several: a position
//! has to be able to name a row inside a revision, and that position is what a replay client
//! sends back to resume it.

use serde::Deserialize;
use serde::Serialize;

use crate::ObjKey;
use crate::PartKey;
use crate::Rev;

/// A position in a source's `(rev, key)` order: the rows at or before it have been consumed.
///
/// `key: None` is the end of revision `rev`, so `Cursor::whole(rev)` is "everything up to and
/// including revision `rev`". `key: Some(k)` is inside revision `rev`: its rows up to and
/// including key `k` have been consumed and the rest of the revision has not.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Cursor<K> {
    pub rev: Rev,
    pub key: Option<K>,
}

impl<K> Cursor<K> {
    /// The end of revision `rev`.
    pub const fn whole(rev: Rev) -> Self {
        Self { rev, key: None }
    }

    /// Inside revision `rev`, after the row of `key`.
    pub const fn within(rev: Rev, key: K) -> Self {
        Self {
            rev,
            key: Some(key),
        }
    }

    /// The highest rev every row of which is at or before this cursor: `rev` when the cursor
    /// ends it, the rev before when the cursor is inside it. This is the position a consumer
    /// may persist or report as "applied through": a restart from it re-reads the rest of a
    /// split revision instead of skipping it.
    pub fn settled_rev(&self) -> Rev {
        match self.key {
            None => self.rev,
            Some(_) => self.rev - 1,
        }
    }

    /// Whether the cursor ends revision `rev` or is past it.
    pub fn is_past(&self, rev: Rev) -> bool {
        self.settled_rev() >= rev
    }
}

impl<K: Ord> Cursor<K> {
    /// Whether the row of `key` at `rev` is after the cursor: not yet consumed.
    pub fn precedes(&self, rev: Rev, key: &K) -> bool {
        rev > self.rev || (rev == self.rev && self.key.as_ref().is_some_and(|at| key > at))
    }
}

/// Cursors order as the positions they name do, in `(rev, key)`: the end of a revision sorts after
/// every row of it.
impl<K: Ord> Ord for Cursor<K> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        self.rev
            .cmp(&other.rev)
            .then_with(|| match (&self.key, &other.key) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (Some(left), Some(right)) => left.cmp(right),
            })
    }
}

impl<K: Ord> PartialOrd for Cursor<K> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<K> Default for Cursor<K> {
    fn default() -> Self {
        Self::whole(0)
    }
}

/// A log row's key. Members sort object first, so an object's rows are one key range.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum LogKey {
    Member { obj: ObjKey, part: PartKey },
}
