-- name: target_current :many
-- param: doc_id String
-- param: drawer_id String
-- param: name String
-- param: inventory_id String
-- returns: marker i64
SELECT 1 AS marker
  FROM big_blobs_drawer_docs AS member
  JOIN big_blobs_drawer_inventories AS inventory USING (drawer_id)
 WHERE member.doc_id = :doc_id
   AND member.drawer_id = :drawer_id
   AND inventory.name = :name
   AND inventory.doc_id = :inventory_id;
