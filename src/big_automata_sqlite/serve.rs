//! The responder's reads. Every function takes the one read snapshot its caller began and the
//! `Judge` of the principal's verdicts in it (the store's access policy, asked once per part),
//! decides access from them, and reads under that snapshot.

use big_automata::part_store::AccessPolicy;
use big_automata::part_store::AuthorizedPage;
use big_automata::part_store::Judge;
use big_automata::part_store::LeafEntry;
use big_automata::part_store::LeafPage;
use big_automata::part_store::LeafPageFill;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::ObjState;
use big_automata::part_store::ReadVerdict;
use big_automata::rev::Limits;
use big_automata_rpc_core::BuckLevel;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::bucket_summary::BucketSummary;
use big_automata_rpc_core::bucket_summary::BucketSummaryRaw;
use big_automata_rpc_core::bucket_summary::BucketSummaryState;
use big_automata_rpc_core::part::Generation;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_rpc_core::part::PartDirtyCount;
use big_automata_rpc_core::part::PartSummary;
use big_automata_rpc_core::part::PayloadDigest;
use sqlite_rs::QueryExecutor;
use sqlite_rs::Sql;

use crate::buckets::buck_raw;
use crate::buckets::deepest_index;
use crate::buckets::deepest_range;
use crate::buckets::from_raw;
use crate::interlude::*;
use crate::keys::BlobKey;
use crate::log;
use crate::log::Arm;
use crate::read;
use crate::sql;
use crate::sqlite::queries;

/// Each object route's verdict, and what it carries: permitted while the policy grants the
/// object itself, or the object is a live member of a part the policy grants. The latter carries
/// its member rows (removals included) in every granted part it has a row in, the former in
/// every part it has a row in. The rows to read come back as `(object, bound, part)`, one per
/// granted part of each permitted route, for a single batched arm.
async fn object_routes<'a, P: AccessPolicy<X>, X: QueryExecutor>(
    x: &X,
    judge: &mut Judge<'_, P, X>,
    routes: &'a LogRoutes,
    arm: &mut Vec<(&'a ObjKey, Rev, PartKey)>,
) -> Res<Vec<ReadVerdict>> {
    let objs = routes.objects.keys().collect::<Vec<_>>();
    let member_parts = read::member_parts(x, &objs).await?;
    // Every verdict the loop below needs, asked in one call each however many routes there are.
    judge.prefetch_objects(objs.iter().copied()).await?;
    judge
        .prefetch_parts(member_parts.values().flatten().map(|(part, _)| part))
        .await?;
    let mut verdicts = Vec::with_capacity(objs.len());
    for (obj, lo) in &routes.objects {
        let owned = judge.object_verdict(obj).await?.is_granted();
        let mut permitted = owned;
        let mut granted = Vec::new();
        for (part, live) in member_parts.get(obj).into_iter().flatten() {
            if owned {
                granted.push(part.clone());
            } else if judge.grants(part).await? {
                permitted |= live;
                granted.push(part.clone());
            }
        }
        verdicts.push(if permitted {
            ReadVerdict::Permitted
        } else {
            ReadVerdict::Denied
        });
        if permitted {
            arm.extend(granted.into_iter().map(|part| (obj, *lo, part)));
        }
    }
    Ok(verdicts)
}

pub async fn read_authorized<P: AccessPolicy<X>, X: QueryExecutor>(
    x: &X,
    judge: &mut Judge<'_, P, X>,
    routes: &LogRoutes,
    after: Rev,
    until: Rev,
    limits: Limits,
    page: &mut AuthorizedPage,
) -> Res<()> {
    assert!(
        after <= until,
        "read window ({after}, {until}] runs backwards"
    );
    let latest = read::latest_rev(x).await?;
    assert!(
        until <= latest,
        "read until {until} past the committed rev {latest}"
    );

    page.parts.clear();
    page.generations.clear();
    judge.prefetch_parts(routes.parts.keys()).await?;
    for part in routes.parts.keys() {
        page.parts
            .push(ReadVerdict::from(judge.verdict(part).await?));
    }
    let permitted = routes
        .parts
        .keys()
        .zip(&page.parts)
        .filter(|(_, verdict)| **verdict == ReadVerdict::Permitted)
        .map(|(part, _)| part)
        .collect::<Vec<_>>();
    let lives = read::part_generations(x, &permitted).await?;
    page.generations
        .extend(
            routes
                .parts
                .keys()
                .zip(&page.parts)
                .map(|(part, verdict)| match verdict {
                    ReadVerdict::Permitted => lives.get(part).copied().unwrap_or_default(),
                    _ => Generation::default(),
                }),
        );
    let mut objects_in = Vec::new();
    page.objects = object_routes(x, judge, routes, &mut objects_in).await?;

    if after == until {
        // The empty window: verdicts only.
        page.rows.entries.clear();
        page.rows.through = until;
    } else {
        let mut arms = Vec::new();
        if !permitted.is_empty() {
            arms.push(Arm::Parts(
                routes
                    .parts
                    .iter()
                    .zip(&page.parts)
                    .filter(|(_, verdict)| **verdict == ReadVerdict::Permitted)
                    .map(|((part, lo), _)| (part, *lo))
                    .collect(),
            ));
        }
        if !objects_in.is_empty() {
            arms.push(Arm::ObjectsIn(objects_in));
        }
        (page.rows.entries, page.rows.through) =
            log::read_arms(x, &arms, after, until, limits).await?;
        // A part's rows are the same for every reader of the store: the policy drops those of the
        // objects it does not list to this one (the individual serving the read lacks standing).
        // The window's end stays: a row dropped here is not one the reader is owed.
        judge
            .prefetch_listed(page.rows.entries.iter().map(|entry| {
                let big_automata::part_store::LogKey::Member { obj, .. } = &entry.key;
                obj
            }))
            .await?;
        let mut kept = Vec::with_capacity(page.rows.entries.len());
        for entry in std::mem::take(&mut page.rows.entries) {
            let big_automata::part_store::LogKey::Member { obj, .. } = &entry.key;
            if judge.lists(obj).await? {
                kept.push(entry);
            }
        }
        page.rows.entries = kept;
    }
    page_payloads(x, page).await
}

/// The payload of every object with a live row in the page, sorted by object, each once.
async fn page_payloads(x: &impl QueryExecutor, page: &mut AuthorizedPage) -> Res<()> {
    let objs = page
        .rows
        .entries
        .iter()
        .filter(|entry| entry.value.is_some())
        .map(|entry| match &entry.key {
            big_automata::part_store::LogKey::Member { obj, .. } => obj,
        })
        .collect::<BTreeSet<_>>();
    page.payloads.clear();
    for chunk in sql::chunk_rows(objs.into_iter().collect(), 1, 0) {
        let mut query =
            Sql::new("SELECT obj_key, payload FROM big_automata_objs WHERE obj_key IN ");
        query.bind_list(chunk.iter().map(|obj| obj.blob()));
        for (obj, payload) in query.query(x).await?.all::<(Vec<u8>, String)>()? {
            page.payloads.push((
                ObjKey::from_blob(&obj),
                serde_json::from_str::<ObjPayload>(&payload)
                    .expect("a stored payload is valid JSON"),
            ));
        }
    }
    page.payloads
        .sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    Ok(())
}

pub async fn part_summaries<P: AccessPolicy<X>, X: QueryExecutor>(
    x: &X,
    judge: &mut Judge<'_, P, X>,
    parts: &[(PartKey, Rev)],
) -> Res<Vec<Option<PartSummary>>> {
    judge
        .prefetch_parts(parts.iter().map(|(part, _)| part))
        .await?;
    let mut summaries = Vec::with_capacity(parts.len());
    for (part, since) in parts {
        if !judge.grants(part).await? {
            summaries.push(None);
            continue;
        }
        let since = sql::rev_bound(*since);
        let member_changes = queries::part_member_changes(x, part.blob(), since).await?;
        // A policy may grant a part the store holds no row for (the group-part policy grants a
        // declared one that nothing has written yet): it has no life to name.
        let (latest_cursor, generation) = match queries::part_row(x, part.blob()).await? {
            Some(row) => (
                sql::rev_from_sql(row.latest_cursor),
                sql::generation_from_sql(&row.generation),
            ),
            None => (0, Generation::default()),
        };
        summaries.push(Some(PartSummary {
            generation,
            latest_cursor,
            member_count: read::member_count(x, part).await?,
            deepest_bucket_level: BuckId::MAX_LEVEL,
            dirty: PartDirtyCount {
                member_changes: u64::try_from(member_changes).expect(ERROR_IMPOSSIBLE),
            },
        }));
    }
    Ok(summaries)
}

/// The objects' states as the principal may see them: the content, and the live parts the
/// policy grants. `None` for an object that is a live member of none, unless the policy grants
/// the object itself, which is readable with no granted part.
pub async fn readable_obj_states<P: AccessPolicy<X>, X: QueryExecutor>(
    x: &X,
    judge: &mut Judge<'_, P, X>,
    objs: &[ObjKey],
) -> Res<Vec<Option<ObjState>>> {
    let mut states = read::obj_states(x, objs).await?;
    // The policy is asked about every part and object these states name in one call each.
    judge
        .prefetch_parts(states.iter().flatten().flat_map(|state| state.parts.iter()))
        .await?;
    judge.prefetch_objects(objs).await?;
    judge.prefetch_listed(objs).await?;
    let mut readable_states = Vec::with_capacity(states.len());
    for (obj, state) in objs.iter().zip(&mut states) {
        let Some(mut state) = state.take().filter(|state| state.content.is_some()) else {
            readable_states.push(None);
            continue;
        };
        let mut readable = BTreeSet::new();
        for part in &state.parts {
            if judge.grants(part).await? {
                readable.insert(part.clone());
            }
        }
        state.parts = readable;
        let owned = judge.object_verdict(obj).await?.is_granted();
        let listed = judge.lists(obj).await?;
        readable_states.push((listed && (owned || !state.parts.is_empty())).then_some(state));
    }
    Ok(readable_states)
}

pub async fn bucket_list<P: AccessPolicy<X>, X: QueryExecutor>(
    x: &X,
    judge: &mut Judge<'_, P, X>,
    part: &PartKey,
    from: BuckId,
    to_level: BuckLevel,
    since: Rev,
    limit: usize,
) -> Res<Option<Vec<BucketSummary>>> {
    if !judge.grants(part).await? {
        return Ok(None);
    }
    let last = BuckId::new(to_level, u16::MAX);
    if from > last {
        return Ok(Some(Vec::new()));
    }
    let rows = queries::bucket_list(
        x,
        part.blob(),
        buck_raw(from),
        buck_raw(last),
        sql::rev_bound(since),
        sql::limit(limit),
    )
    .await?;
    Ok(Some(
        rows.into_iter()
            .map(|row| {
                BucketSummaryState::from(BucketSummaryRaw {
                    changed_at: sql::rev_from_sql(row.changed_at),
                    live_count: u32::try_from(row.live_count).expect(ERROR_IMPOSSIBLE),
                    dead_count: u32::try_from(row.dead_count).expect(ERROR_IMPOSSIBLE),
                    live_fp: row.live_fp as u64,
                    dead_fp: row.dead_fp as u64,
                })
                .summary(from_raw(row.buck_id))
            })
            .collect(),
    ))
}

/// Rows read per statement while a leaf page fills: a page ends at its limit or byte budget,
/// so the bucket is never read whole.
const LEAF_CHUNK: usize = 32;

pub async fn bucket_leaves<P: AccessPolicy<X>, X: QueryExecutor>(
    x: &X,
    judge: &mut Judge<'_, P, X>,
    part: &PartKey,
    bucks: &[(BuckId, Option<ObjKey>)],
    since: Rev,
    limit: usize,
    byte_budget: usize,
) -> Res<Option<Vec<LeafPage>>> {
    if !judge.grants(part).await? {
        return Ok(None);
    }
    let mut leaves = Vec::with_capacity(bucks.len());
    for (buck, after) in bucks {
        let changed_at = queries::bucket_changed_at(x, part.blob(), buck_raw(*buck)).await?;
        if changed_at.is_none_or(|changed_at| sql::rev_from_sql(changed_at) <= since) {
            leaves.push(LeafPage::default());
            continue;
        }
        let (start, end) = deepest_range(*buck);
        let (mut after_buck, mut after_key) = match after {
            None => (-1, Vec::new()),
            Some(after) => {
                let index = deepest_index(after);
                assert!(
                    (start..end).contains(&index),
                    "leaf cursor {after} is not in bucket {buck:?}"
                );
                (index, after.blob())
            }
        };
        // One more row than the page can hold is all it can need (the one that sets `more`).
        let chunk = LEAF_CHUNK.min(limit.saturating_add(1));
        let mut fill = LeafPageFill::new(limit, byte_budget);
        'chunks: loop {
            let rows = queries::bucket_leaves(
                x,
                part.blob(),
                start,
                end,
                after_buck,
                after_key.clone(),
                sql::limit(chunk),
            )
            .await?;
            let exhausted = rows.len() < chunk;
            if let Some(last) = rows.last() {
                after_buck = last.buck;
                after_key = last.obj_key.clone();
            }
            for row in rows {
                // `more` set means the entry that ended the page was read: no further row or
                // chunk is needed.
                if !fill.push(LeafEntry {
                    obj: ObjKey::from_blob(&row.obj_key),
                    live: (row.live == 1).then(|| {
                        PayloadDigest(
                            row.digest
                                .expect("a live member has a payload")
                                .try_into()
                                .expect("a stored digest is 32 bytes"),
                        )
                    }),
                }) {
                    break 'chunks;
                }
            }
            if exhausted {
                break;
            }
        }
        let page = fill.finish();
        leaves.push(page);
    }
    Ok(Some(leaves))
}
