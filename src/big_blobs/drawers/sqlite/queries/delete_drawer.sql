-- name: delete_drawer :exec
-- param: drawer_id String
DELETE FROM big_blobs_drawers
 WHERE drawer_id = :drawer_id;
