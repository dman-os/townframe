-- name: delete_tag :exec
-- param: name Vec<u8>
DELETE FROM iroh_blobs_opfs_tag
 WHERE name = :name
