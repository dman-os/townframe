-- name: all_entries :many
-- returns: hash Vec<u8>, kind i64, size i64, file_id Option<i64>, bitfield Option<Vec<u8>>, outboard Option<Vec<u8>>, provider Option<String>
SELECT hash
     , kind
     , size
     , file_id
     , bitfield
     , outboard
     , provider
  FROM iroh_blobs_opfs_entry
