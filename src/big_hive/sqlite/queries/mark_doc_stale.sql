-- name: mark_doc_stale :exec
-- param: tree_id Vec<u8>
INSERT INTO hive_doc_freshness (tree_id, source_peer, stale)
VALUES (:tree_id, NULL, 1)
    ON CONFLICT (tree_id) DO UPDATE
   SET stale = 1
