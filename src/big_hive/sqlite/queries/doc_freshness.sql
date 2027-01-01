-- name: doc_freshness :optional
-- param: tree_id Vec<u8>
-- returns: source_peer Option<Vec<u8>>, stale bool
SELECT source_peer
     , stale
  FROM hive_doc_freshness
 WHERE tree_id = :tree_id
