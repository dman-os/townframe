-- name: delete_drawer_inventories :exec
-- param: drawer_id String
DELETE FROM big_blobs_drawer_inventories
 WHERE drawer_id = :drawer_id;
