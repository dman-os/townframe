-- name: drawer_holds_blob :many
-- param: drawer_id String
-- param: digest String
-- returns: marker i64
SELECT 1 AS marker
  FROM big_blobs_drawer_inventories AS inventory
  JOIN big_blobs_admission_pairs AS pair ON pair.inventory_id = inventory.doc_id
 WHERE inventory.drawer_id = :drawer_id
   AND pair.digest = :digest
   AND pair.length_octets IS NOT NULL
 LIMIT 1;
