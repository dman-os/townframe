-- name: record_doc_source :exec
-- param: tree_id Vec<u8>
-- param: source_peer Vec<u8>
INSERT INTO hive_doc_freshness (tree_id, source_peer, stale)
VALUES (:tree_id, :source_peer, 0)
    ON CONFLICT (tree_id) DO UPDATE
   SET source_peer = excluded.source_peer
     , stale = 0
