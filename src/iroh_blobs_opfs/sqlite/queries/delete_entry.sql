-- name: delete_entry :exec
-- param: hash Vec<u8>
DELETE FROM iroh_blobs_opfs_entry
 WHERE hash = :hash
