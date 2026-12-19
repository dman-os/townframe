-- name: drawer_inventories :many
-- param: drawer_id String
-- returns: name String, doc_id String
SELECT name
     , doc_id
  FROM big_blobs_drawer_inventories
 WHERE drawer_id = :drawer_id
 ORDER BY name;
