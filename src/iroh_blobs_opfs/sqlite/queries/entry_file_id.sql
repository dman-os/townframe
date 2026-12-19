-- name: entry_file_id :optional
-- param: hash Vec<u8>
-- returns: file_id Option<i64>
SELECT file_id
  FROM iroh_blobs_opfs_entry
 WHERE hash = :hash
