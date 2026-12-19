-- name: upsert_tag :exec
-- param: name Vec<u8>
-- param: hash Vec<u8>
-- param: format i64
INSERT INTO iroh_blobs_opfs_tag (name, hash, format)
VALUES (:name, :hash, :format)
ON CONFLICT(name) DO UPDATE
   SET hash = excluded.hash
     , format = excluded.format
