//! Reading the log: a page of rows in `(rev, key)` order.
//!
//! A read is a set of *arms*, each an index range query (the whole member log, a part's rows,
//! an object's rows). Every arm is bounded by the page's size, so a page
//! costs the page and not the backlog behind it, and the arms' rows are merged in Rust.
//!
//! A page is hard-capped, and each arm is asked for `max_entries + 1` rows:
//!
//! - The merged first `k = max_entries + 1` rows are exactly the first `k` of the union of all
//!   arms, because no arm can hide a row that sorts before its own `k`th.
//! - The page takes those rows in order until a limit stops it. The row that stops it is only
//!   looked at, to tell whether the page ends inside a revision or at its end.
//!
//! Each arm resumes after a cursor in `(rev, key)` order as a row-value range, so a page in
//! the middle of a revision costs the page too: the statement seeks to the cursor's row
//! instead of reading the revision again from its first row.

use std::cmp::Ordering;

use big_automata::part_store::LogEntry;
use big_automata::part_store::LogKey;
use big_automata::part_store::LogSelector;
use big_automata::part_store::Membership;
use big_automata::part_store::log_row_bytes;
use big_automata::rev::Cursor;
use big_automata::rev::Entry;
use big_automata::rev::Filler;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::Rev;
use sqlite_rs::QueryExecutor;
use sqlite_rs::Sql;
use utils_rs::prelude::Res;

use crate::keys::BlobKey;
use crate::sql;
use crate::sqlite::queries;

/// One index range of the log, carrying the rows after the cursor `lo`.
pub enum Arm<'a> {
    AllMembers,
    /// A part route: the part's member rows.
    Part {
        part: &'a PartKey,
        lo: &'a Cursor<LogKey>,
    },
    /// An object route: the object's member rows in every part.
    Object {
        obj: &'a ObjKey,
        lo: &'a Cursor<LogKey>,
    },
    /// An object route of a principal: the object's member rows in `parts`, the ones of its
    /// parts the policy granted it (a statement's worth of them: a route over more is several
    /// arms).
    ObjectIn {
        obj: &'a ObjKey,
        lo: &'a Cursor<LogKey>,
        parts: Vec<PartKey>,
    },
}

impl Arm<'_> {
    fn lo(&self) -> Option<&Cursor<LogKey>> {
        match self {
            Arm::AllMembers => None,
            Arm::Part { lo, .. } | Arm::Object { lo, .. } | Arm::ObjectIn { lo, .. } => Some(lo),
        }
    }
}

type LogEntryRow = Entry<LogKey, LogEntry>;

fn member_value(live: i64, added_at: i64) -> Option<LogEntry> {
    (live == 1).then(|| {
        LogEntry::Member(Membership {
            added_at: sql::rev_from_sql(added_at),
        })
    })
}

/// Where an arm's statement starts, as the row-value range every route statement takes: rows at
/// or after `(rev, first[, second])` in the arm's own key order, and the row exactly there only
/// if `with_tie`.
///
/// The full key compares object before part. A part arm starts at the cursor's object and
/// includes that object only if the fixed part sorts later. An object arm compares the fixed
/// object first: if it differs, the entire cursor revision is either before or after the bound.
struct Lower {
    rev: Rev,
    first: Vec<u8>,
    second: Vec<u8>,
    with_tie: i64,
}

impl Lower {
    fn start_of(rev: Rev) -> Self {
        Self {
            rev,
            first: Vec::new(),
            second: Vec::new(),
            with_tie: 1,
        }
    }

    fn of(arm: &Arm<'_>, cursor: &Cursor<LogKey>) -> Self {
        let Some(LogKey::Member {
            obj: at_obj,
            part: at_part,
        }) = &cursor.key
        else {
            return Self::start_of(cursor.rev.saturating_add(1));
        };
        let rev = cursor.rev;
        match arm {
            Arm::AllMembers => Self {
                rev,
                first: at_obj.blob().to_vec(),
                second: at_part.blob().to_vec(),
                with_tie: 0,
            },
            Arm::Part { part, .. } => Self {
                rev,
                first: at_obj.blob().to_vec(),
                second: Vec::new(),
                with_tie: i64::from(*part > at_part),
            },
            Arm::Object { obj, .. } | Arm::ObjectIn { obj, .. } => match (*obj).cmp(at_obj) {
                Ordering::Less => Self::start_of(rev.saturating_add(1)),
                Ordering::Greater => Self::start_of(rev),
                Ordering::Equal => Self {
                    rev,
                    first: at_part.blob(),
                    second: Vec::new(),
                    with_tie: 0,
                },
            },
        }
    }
}

/// The arm's rows after `after` and its own bound, up to `hi`, at most `limit`, in `(rev, key)`
/// order.
async fn fetch(
    x: &impl QueryExecutor,
    ns: i64,
    arm: &Arm<'_>,
    after: &Cursor<LogKey>,
    hi: Rev,
    limit: usize,
) -> Res<Vec<LogEntryRow>> {
    let lo = match arm.lo() {
        Some(bound) if bound.cmp(after) == Ordering::Greater => bound,
        _ => after,
    };
    let from = Lower::of(arm, lo);
    if from.rev > hi {
        return Ok(Vec::new());
    }
    let (from_rev, hi, limit) = (
        sql::rev_to_sql(from.rev),
        sql::rev_bound(hi),
        sql::limit(limit),
    );
    Ok(match arm {
        Arm::AllMembers => queries::all_member_rows(
            x,
            ns,
            from_rev,
            from.first,
            from.second,
            from.with_tie,
            hi,
            limit,
        )
        .await?
        .into_iter()
        .map(|row| LogEntryRow {
            key: LogKey::Member {
                obj: ObjKey::from_blob(&row.obj_key),
                part: PartKey::from_blob(&row.part_key),
            },
            rev: sql::rev_from_sql(row.rev),
            value: member_value(row.live, row.added_at),
        })
        .collect(),
        Arm::Part { part, .. } => queries::route_part_rows(
            x,
            ns,
            part.blob(),
            from_rev,
            from.first,
            from.with_tie,
            hi,
            limit,
        )
        .await?
        .into_iter()
        .map(|row| LogEntryRow {
            key: LogKey::Member {
                obj: ObjKey::from_blob(&row.obj_key),
                part: (*part).clone(),
            },
            rev: sql::rev_from_sql(row.rev),
            value: member_value(row.live, row.added_at),
        })
        .collect(),
        Arm::Object { obj, .. } => queries::route_object_rows(
            x,
            ns,
            obj.blob(),
            from_rev,
            from.first,
            from.with_tie,
            hi,
            limit,
        )
        .await?
        .into_iter()
        .map(|row| object_entry(obj, row.part_key, row.rev, row.live, row.added_at))
        .collect(),
        Arm::ObjectIn { obj, parts, .. } => {
            let mut query = Sql::new(
                "SELECT part_key
                      , rev
                      , live
                      , added_at
                   FROM big_automata_members
                  WHERE namespace_id = ",
            );
            query.bind(ns).push(" AND obj_key = ").bind(obj.blob());
            query.push(" AND (rev, part_key) >= (");
            query.bind(from_rev);
            query.push(", ");
            query.bind(from.first.clone());
            query.push(") AND (");
            query.bind(from.with_tie);
            query.push(" OR (rev, part_key) != (");
            query.bind(from_rev);
            query.push(", ");
            query.bind(from.first);
            query.push(")) AND rev <= ");
            query.bind(hi);
            query.push(" AND part_key IN ");
            query.bind_list(parts.iter().map(|part| part.blob()));
            query.push(" ORDER BY rev, part_key LIMIT ");
            query.bind(limit);
            query
                .query(x)
                .await?
                .all::<(Vec<u8>, i64, i64, i64)>()?
                .into_iter()
                .map(|(part, rev, live, added_at)| object_entry(obj, part, rev, live, added_at))
                .collect()
        }
    })
}

fn object_entry(obj: &ObjKey, part: Vec<u8>, rev: i64, live: i64, added_at: i64) -> LogEntryRow {
    LogEntryRow {
        key: LogKey::Member {
            obj: obj.clone(),
            part: PartKey::from_blob(&part),
        },
        rev: sql::rev_from_sql(rev),
        value: member_value(live, added_at),
    }
}

/// The first `limit` rows of the arms together, in `(rev, key)` order, each row once (a row on
/// a part route and an object route comes back from both).
async fn fetch_merged(
    x: &impl QueryExecutor,
    ns: i64,
    arms: &[Arm<'_>],
    after: &Cursor<LogKey>,
    hi: Rev,
    limit: usize,
) -> Res<Vec<LogEntryRow>> {
    let mut rows = Vec::new();
    for arm in arms {
        rows.extend(fetch(x, ns, arm, after, hi, limit).await?);
    }
    rows.sort_unstable_by(|left, right| (left.rev, &left.key).cmp(&(right.rev, &right.key)));
    rows.dedup_by(|right, left| left.rev == right.rev && left.key == right.key);
    rows.truncate(limit);
    Ok(rows)
}

/// Fill `page` with the arms' rows of namespace `ns` after `after` up to `until`.
pub async fn read_arms(
    x: &impl QueryExecutor,
    ns: i64,
    arms: &[Arm<'_>],
    after: &Cursor<LogKey>,
    until: Rev,
    limits: Limits,
    page: &mut Page<LogKey, LogEntry>,
) -> Res<()> {
    let fetched = fetch_merged(
        x,
        ns,
        arms,
        after,
        until,
        limits.max_entries.get().saturating_add(1),
    )
    .await?;
    let mut fill = Filler::new(page, limits);
    for row in fetched {
        let cost = log_row_bytes(&row.key, row.value.as_ref());
        if !fill.has_room(cost) {
            fill.cut(row.rev);
            return Ok(());
        }
        fill.push(row, cost);
    }
    fill.finish(until);
    Ok(())
}

/// An unauthorized read of what `selector` selects in namespace `ns`.
pub async fn read_selected(
    x: &impl QueryExecutor,
    ns: i64,
    selector: &LogSelector,
    after: &Cursor<LogKey>,
    until: Rev,
    limits: Limits,
    page: &mut Page<LogKey, LogEntry>,
) -> Res<()> {
    let arms = match selector {
        LogSelector::All => vec![Arm::AllMembers],
        LogSelector::Routes(routes) => routes
            .parts
            .iter()
            .map(|(part, lo)| Arm::Part { part, lo })
            .chain(
                routes
                    .objects
                    .iter()
                    .map(|(obj, lo)| Arm::Object { obj, lo }),
            )
            .collect(),
    };
    read_arms(x, ns, &arms, after, until, limits, page).await
}
