-- name: inventory_drawers :many
-- param: doc_id String
-- returns: drawer_id String
SELECT drawer_id
  FROM big_blobs_drawer_inventories
 WHERE doc_id = :doc_id
 ORDER BY drawer_id;
