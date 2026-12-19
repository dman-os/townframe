-- name: known_inventory :many
-- param: document_id String
-- returns: marker i64
SELECT 1 AS marker
  FROM big_blobs_drawer_inventories
 WHERE doc_id = :document_id
 UNION ALL
SELECT 1 AS marker
  FROM big_blobs_writer_targets
 WHERE inventory_id = :document_id
 UNION ALL
SELECT 1 AS marker
  FROM big_blobs_writer_effects
 WHERE inventory_id = :document_id
 UNION ALL
SELECT 1 AS marker
  FROM big_blobs_inventory_registry
 WHERE inventory_id = :document_id
 LIMIT 1;
