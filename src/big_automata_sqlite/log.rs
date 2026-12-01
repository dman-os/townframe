//! Reading the log: a page of rows in `(rev, key)` order.
//!
//! A read is a set of *arms*, each an index range query (the whole member log, a part's rows,
//! an object's rows). Every arm is bounded by the page's size, so a page
//! costs the page and not the backlog behind it, and the arms' rows are merged in Rust.
//!
//! A page never splits a revision, and each arm is asked for `max_entries + 1` rows:
//!
//! - The merged first `k = max_entries + 1` rows are exactly the first `k` of the union of all
//!   arms, because no arm can hide a row that sorts before its own `k`th.
//! - A revision other than the last one fetched is therefore whole. The last one is whole only
//!   if fewer than `k` rows came back. Otherwise the rows before it number at most
//!   `max_entries` and it holds at least the one that made `k`, so it cannot fit and it ends
//!   the page. The exception is the first revision, which always goes in whole, however big:
//!   it is fetched again without a bound.

use std::num::NonZeroUsize;

use big_automata::part_store::LogEntry;
use big_automata::part_store::LogKey;
use big_automata::part_store::LogSelector;
use big_automata::part_store::Membership;
use big_automata::part_store::log_row_bytes;
use big_automata::rev::Entry;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata_rpc_core::Rev;
use sqlite_rs::QueryExecutor;
use sqlite_rs::Sql;

use crate::interlude::*;
use crate::keys::BlobKey;
use crate::sql;
use crate::sqlite::queries;

/// One index range query of the log. A route-shaped arm carries every route of its kind, so a
/// round over thousands of routes is a few statements and not a statement per route.
pub enum Arm<'a> {
    AllMembers,
    /// The part routes: each part's member rows past its `lo`.
    Parts(Vec<(&'a PartKey, Rev)>),
    /// The object routes: each object's member rows in every part, past its `lo`.
    Objects(Vec<(&'a ObjKey, Rev)>),
    /// The object routes of a principal: each `(object, lo, part)` is one of the object's parts the
    /// policy granted it, and the arm carries the object's member rows in those parts.
    ObjectsIn(Vec<(&'a ObjKey, Rev, PartKey)>),
}

/// The part routes one statement joins. Each is a subselect of its own, so each stops at the
/// page's size however deep its backlog is (a part can be far behind), and a compound select
/// holds at most 500 of them.
const PARTS_PER_STATEMENT: usize = 200;

type LogEntryRow = Entry<LogKey, LogEntry>;

fn member_value(live: i64, added_at: i64) -> Option<LogEntry> {
    (live == 1).then(|| {
        LogEntry::Member(Membership {
            added_at: sql::rev_from_sql(added_at),
        })
    })
}

type MemberRow = (Vec<u8>, Vec<u8>, i64, i64, i64);

fn member_entry((obj, part, rev, live, added_at): MemberRow) -> LogEntryRow {
    LogEntryRow {
        key: LogKey::Member {
            obj: ObjKey::from_blob(&obj),
            part: PartKey::from_blob(&part),
        },
        rev: sql::rev_from_sql(rev),
        value: member_value(live, added_at),
    }
}

/// The arm's rows in `(max(after, route lo), hi]`, at most `limit` per statement, in
/// `(rev, key)` order within one.
async fn fetch(
    x: &impl QueryExecutor,
    arm: &Arm<'_>,
    after: Rev,
    hi: Rev,
    limit: usize,
) -> Res<Vec<LogEntryRow>> {
    if after >= hi {
        return Ok(Vec::new());
    }
    let (hi_rev, hi, limit) = (hi, sql::rev_bound(hi), sql::limit(limit));
    let past = |lo: Rev| sql::rev_bound(after.max(lo));
    let mut rows = Vec::new();
    match arm {
        Arm::AllMembers => {
            rows.extend(
                queries::all_member_rows(x, past(0), hi, limit)
                    .await?
                    .into_iter()
                    .map(|row| LogEntryRow {
                        key: LogKey::Member {
                            obj: ObjKey::from_blob(&row.obj_key),
                            part: PartKey::from_blob(&row.part_key),
                        },
                        rev: sql::rev_from_sql(row.rev),
                        value: member_value(row.live, row.added_at),
                    }),
            );
        }
        Arm::Parts(routes) => {
            let routes = routes
                .iter()
                .filter(|(_, lo)| after.max(*lo) < hi_rev)
                .collect::<Vec<_>>();
            for chunk in routes.chunks(PARTS_PER_STATEMENT) {
                let mut query = Sql::new("");
                for (at, (part, lo)) in chunk.iter().enumerate() {
                    query.push(if at == 0 { "" } else { " UNION ALL " });
                    query.push(
                        "SELECT * FROM (SELECT obj_key
                                              , part_key
                                              , rev
                                              , live
                                              , added_at
                                           FROM big_automata_members
                                          WHERE part_key = ",
                    );
                    query.bind(part.blob());
                    query.push(" AND rev > ");
                    query.bind(past(*lo));
                    query.push(" AND rev <= ");
                    query.bind(hi);
                    query.push(" ORDER BY rev, obj_key LIMIT ");
                    query.bind(limit);
                    query.push(")");
                }
                rows.extend(
                    query
                        .query(x)
                        .await?
                        .all::<MemberRow>()?
                        .into_iter()
                        .map(member_entry),
                );
            }
        }
        Arm::Objects(routes) => {
            for chunk in sql::chunk_rows(routes.iter().collect::<Vec<_>>(), 2, 3) {
                let mut query = Sql::new("WITH r(obj_key, lo) AS (");
                sql::push_values(
                    &mut query,
                    chunk.iter().map(|(obj, lo)| (obj.blob(), past(*lo))),
                );
                query.push(
                    ") SELECT m.obj_key
                            , m.part_key
                            , m.rev
                            , m.live
                            , m.added_at
                         FROM r
                         JOIN big_automata_members AS m
                           ON m.obj_key = r.obj_key
                        WHERE m.rev > r.lo
                          AND m.rev <= ",
                );
                query.bind(hi);
                query.push(" ORDER BY m.rev, m.obj_key, m.part_key LIMIT ");
                query.bind(limit);
                rows.extend(
                    query
                        .query(x)
                        .await?
                        .all::<MemberRow>()?
                        .into_iter()
                        .map(member_entry),
                );
            }
        }
        Arm::ObjectsIn(routes) => {
            for chunk in sql::chunk_rows(routes.iter().collect::<Vec<_>>(), 3, 2) {
                let mut query = Sql::new("WITH r(obj_key, part_key, lo) AS (");
                sql::push_values(
                    &mut query,
                    chunk
                        .iter()
                        .map(|(obj, lo, part)| (obj.blob(), part.blob(), past(*lo))),
                );
                query.push(
                    ") SELECT m.obj_key
                            , m.part_key
                            , m.rev
                            , m.live
                            , m.added_at
                         FROM r
                         JOIN big_automata_members AS m
                           ON m.obj_key = r.obj_key
                          AND m.part_key = r.part_key
                        WHERE m.rev > r.lo
                          AND m.rev <= ",
                );
                query.bind(hi);
                query.push(" ORDER BY m.rev, m.obj_key, m.part_key LIMIT ");
                query.bind(limit);
                rows.extend(
                    query
                        .query(x)
                        .await?
                        .all::<MemberRow>()?
                        .into_iter()
                        .map(member_entry),
                );
            }
        }
    }
    Ok(rows)
}

/// The first `limit` rows of the arms together, in `(rev, key)` order, each row once (a row on
/// a part route and an object route comes back from both).
async fn fetch_merged(
    x: &impl QueryExecutor,
    arms: &[Arm<'_>],
    after: Rev,
    hi: Rev,
    limit: usize,
) -> Res<Vec<LogEntryRow>> {
    let mut rows = Vec::new();
    for arm in arms {
        rows.extend(fetch(x, arm, after, hi, limit).await?);
    }
    rows.sort_unstable_by(|left, right| (left.rev, &left.key).cmp(&(right.rev, &right.key)));
    rows.dedup_by(|right, left| left.rev == right.rev && left.key == right.key);
    rows.truncate(limit);
    Ok(rows)
}

/// The page of the arms' rows in `(after, until]`: its entries, and its `through`.
pub async fn read_arms(
    x: &impl QueryExecutor,
    arms: &[Arm<'_>],
    after: Rev,
    until: Rev,
    limits: Limits,
) -> Res<(Vec<LogEntryRow>, Rev)> {
    let max_entries = limits.max_entries.get();
    let max_bytes = limits.max_bytes.map_or(usize::MAX, NonZeroUsize::get);
    let k = max_entries.saturating_add(1);
    let fetched = fetch_merged(x, arms, after, until, k).await?;
    let complete = fetched.len() < k;

    let mut page = Vec::<LogEntryRow>::new();
    let mut bytes = 0_usize;
    let mut through = until;
    let mut remaining = fetched.into_iter().peekable();
    while let Some(first) = remaining.next() {
        let rev = first.rev;
        let mut revision = vec![first];
        while let Some(row) = remaining.next_if(|row| row.rev == rev) {
            revision.push(row);
        }
        let last = remaining.peek().is_none();
        if last && !complete {
            if !page.is_empty() {
                through = page.last().expect(ERROR_IMPOSSIBLE).rev;
                break;
            }
            // The first revision, whole: and whether anything follows decides `through`.
            revision = fetch_merged(x, arms, rev - 1, rev, usize::MAX).await?;
            let more = rev < until && !fetch_merged(x, arms, rev, until, 1).await?.is_empty();
            if more {
                through = rev;
            }
            page = revision;
            break;
        }
        let revision_bytes = revision.iter().fold(0_usize, |bytes, row| {
            bytes.saturating_add(log_row_bytes(&row.key, row.value.as_ref()))
        });
        let fits = page.is_empty()
            || (page.len() + revision.len() <= max_entries
                && bytes.saturating_add(revision_bytes) <= max_bytes);
        if !fits {
            through = page.last().expect(ERROR_IMPOSSIBLE).rev;
            break;
        }
        bytes = bytes.saturating_add(revision_bytes);
        page.extend(revision);
    }
    Ok((page, through))
}

/// An unauthorized read of what `selector` selects.
pub async fn read_selected(
    x: &impl QueryExecutor,
    selector: &LogSelector,
    after: Rev,
    until: Rev,
    limits: Limits,
    page: &mut Page<LogKey, LogEntry>,
) -> Res<()> {
    let arms = match selector {
        LogSelector::All => vec![Arm::AllMembers],
        LogSelector::Routes(routes) => {
            let mut arms = Vec::new();
            if !routes.parts.is_empty() {
                arms.push(Arm::Parts(
                    routes.parts.iter().map(|(part, lo)| (part, *lo)).collect(),
                ));
            }
            if !routes.objects.is_empty() {
                arms.push(Arm::Objects(
                    routes.objects.iter().map(|(obj, lo)| (obj, *lo)).collect(),
                ));
            }
            arms
        }
    };
    (page.entries, page.through) = read_arms(x, &arms, after, until, limits).await?;
    Ok(())
}
