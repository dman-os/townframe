-- name: delete_drawer_docs :exec
-- param: drawer_id String
DELETE FROM big_blobs_drawer_docs
 WHERE drawer_id = :drawer_id;
