-- name: upsert_entry :exec
-- param: hash Vec<u8>
-- param: kind i64
-- param: size i64
-- param: file_id Option<i64>
-- param: bitfield Option<Vec<u8>>
-- param: outboard Option<Vec<u8>>
-- param: provider Option<String>
INSERT INTO iroh_blobs_opfs_entry (hash, kind, size, file_id, bitfield, outboard, provider)
VALUES (:hash, :kind, :size, :file_id, :bitfield, :outboard, :provider)
ON CONFLICT(hash) DO UPDATE
   SET kind = excluded.kind
     , size = excluded.size
     , file_id = excluded.file_id
     , bitfield = excluded.bitfield
     , outboard = excluded.outboard
     , provider = excluded.provider
