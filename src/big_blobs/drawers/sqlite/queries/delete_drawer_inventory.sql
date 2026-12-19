-- name: delete_drawer_inventory :exec
-- param: drawer_id String
-- param: name String
DELETE FROM big_blobs_drawer_inventories
 WHERE drawer_id = :drawer_id
   AND name = :name;
