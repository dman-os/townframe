-- name: writer_target_drawers :many
-- param: inventory_id String
-- returns: drawer_id String
SELECT DISTINCT drawer_id
  FROM big_blobs_writer_targets
 WHERE inventory_id = :inventory_id
 ORDER BY drawer_id;
