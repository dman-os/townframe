//! The reads that need no authorization question, and the object states both audiences share.

use big_automata::part_store::ObjState;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::part::Generation;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_rpc_core::part::PayloadDigest;
use sqlite_rs::QueryExecutor;
use sqlite_rs::Sql;

use crate::interlude::*;
use crate::keys::BlobKey;
use crate::sql;
use crate::sqlite::queries;

pub async fn latest_rev(x: &impl QueryExecutor) -> Res<Rev> {
    Ok(sql::rev_from_sql(queries::meta_rev(x).await?))
}

pub async fn member_count(x: &impl QueryExecutor, part: &PartKey) -> Res<u64> {
    Ok(queries::member_count(x, part.blob())
        .await?
        .map_or(0, |count| u64::try_from(count).expect(ERROR_IMPOSSIBLE)))
}

/// The objects' states, in the order asked: with content, its live parts; without, its pending
/// ones.
pub async fn obj_states(x: &impl QueryExecutor, objs: &[ObjKey]) -> Res<Vec<Option<ObjState>>> {
    let asked = objs.iter().collect::<BTreeSet<_>>();
    let mut content = BTreeMap::new();
    let mut parts = BTreeMap::<ObjKey, BTreeSet<PartKey>>::new();
    let mut pending = BTreeMap::<ObjKey, BTreeSet<PartKey>>::new();
    for chunk in sql::chunk_rows(asked.into_iter().collect(), 1, 1) {
        let keys = || chunk.iter().map(|obj| obj.blob());

        let mut query = Sql::new(
            "SELECT obj_key
                  , payload
                  , digest
               FROM big_automata_objs
              WHERE obj_key IN ",
        );
        query.bind_list(keys());
        for (obj, payload, digest) in query.query(x).await?.all::<(Vec<u8>, String, Vec<u8>)>()? {
            let payload = serde_json::from_str::<ObjPayload>(&payload)
                .expect("a stored payload is valid JSON");
            let digest = PayloadDigest(digest.try_into().expect("a stored digest is 32 bytes"));
            content.insert(ObjKey::from_blob(&obj), (payload, digest));
        }

        let mut query = Sql::new(
            "SELECT m.obj_key
                  , m.part_key
               FROM big_automata_members AS m
              WHERE m.live = 1
                AND m.obj_key IN ",
        );
        query.bind_list(keys());
        for (obj, part) in query.query(x).await?.all::<(Vec<u8>, Vec<u8>)>()? {
            parts
                .entry(ObjKey::from_blob(&obj))
                .or_default()
                .insert(PartKey::from_blob(&part));
        }

        let mut query = Sql::new(
            "SELECT obj_key
                  , part_key
               FROM big_automata_pending
              WHERE obj_key IN ",
        );
        query.bind_list(keys());
        for (obj, part) in query.query(x).await?.all::<(Vec<u8>, Vec<u8>)>()? {
            pending
                .entry(ObjKey::from_blob(&obj))
                .or_default()
                .insert(PartKey::from_blob(&part));
        }
    }
    Ok(objs
        .iter()
        .map(|obj| match content.get(obj) {
            Some(content) => Some(ObjState {
                content: Some(content.clone()),
                parts: parts.get(obj).cloned().unwrap_or_default(),
            }),
            None => pending.get(obj).map(|parts| ObjState {
                content: None,
                parts: parts.clone(),
            }),
        })
        .collect())
}

/// Every part the objects have a member row in, live or removed, with whether it is live.
pub async fn member_parts(
    x: &impl QueryExecutor,
    objs: &[&ObjKey],
) -> Res<BTreeMap<ObjKey, Vec<(PartKey, bool)>>> {
    let mut rows = BTreeMap::<ObjKey, Vec<(PartKey, bool)>>::new();
    for chunk in sql::chunk_rows(objs.to_vec(), 1, 0) {
        let mut query = Sql::new(
            "SELECT obj_key
                  , part_key
                  , live
               FROM big_automata_members
              WHERE obj_key IN ",
        );
        query.bind_list(chunk.iter().map(|obj| obj.blob()));
        for (obj, part, live) in query.query(x).await?.all::<(Vec<u8>, Vec<u8>, i64)>()? {
            rows.entry(ObjKey::from_blob(&obj))
                .or_default()
                .push((PartKey::from_blob(&part), live == 1));
        }
    }
    Ok(rows)
}

/// Objects that hold a payload and are a live member of no part, in key order after `after`:
/// a range of the partial index on `part_count = 0`.
pub async fn partless_objects(
    x: &impl QueryExecutor,
    limit: usize,
    after: Option<&ObjKey>,
) -> Res<Vec<ObjKey>> {
    // The empty blob sorts before every key blob.
    let after = after.map_or_else(Vec::new, BlobKey::blob);
    Ok(queries::partless_objects(x, after, sql::limit(limit))
        .await?
        .iter()
        .map(|obj| ObjKey::from_blob(obj))
        .collect())
}

/// The generation of each of `parts` the store holds a row for, in a statement per batch.
pub async fn part_generations(
    x: &impl QueryExecutor,
    parts: &[&PartKey],
) -> Res<BTreeMap<PartKey, Generation>> {
    let mut found = BTreeMap::new();
    for chunk in sql::chunk_rows(parts.to_vec(), 1, 0) {
        let mut query = Sql::new(
            "SELECT part_key
                  , generation
               FROM big_automata_parts
              WHERE part_key IN ",
        );
        query.bind_list(chunk.iter().map(|part| part.blob()));
        for (part, generation) in query.query(x).await?.all::<(Vec<u8>, Vec<u8>)>()? {
            found.insert(
                PartKey::from_blob(&part),
                sql::generation_from_sql(&generation),
            );
        }
    }
    Ok(found)
}
