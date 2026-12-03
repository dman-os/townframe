-- name: known_inventories :many
-- returns: inventory_id String
SELECT doc_id AS inventory_id
  FROM big_blobs_drawer_inventories
 UNION
SELECT inventory_id
  FROM big_blobs_writer_targets
 UNION
SELECT inventory_id
  FROM big_blobs_writer_effects
 UNION
SELECT inventory_id
  FROM big_blobs_inventory_registry;
