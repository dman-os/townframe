-- name: is_inventory :many
-- param: doc_id String
-- returns: marker i64
SELECT 1 AS marker
  FROM big_blobs_drawer_inventories
 WHERE doc_id = :doc_id
UNION ALL
SELECT 1 AS marker
  FROM big_blobs_writer_targets
 WHERE inventory_id = :doc_id
LIMIT 1;
