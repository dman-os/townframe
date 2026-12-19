-- name: all_tags :many
-- returns: name Vec<u8>, hash Vec<u8>, format i64
SELECT name
     , hash
     , format
  FROM iroh_blobs_opfs_tag
