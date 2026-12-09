-- name: snap_blob_insert :exec
-- param: partition_incarnation i64
-- param: snap_ref String
-- param: cut_lsn i64
-- param: bytes Vec<u8>
INSERT INTO wflow_snap_blobs (
      partition_incarnation
    , snap_ref
    , cut_lsn
    , bytes
)
VALUES (
      :partition_incarnation
    , :snap_ref
    , :cut_lsn
    , :bytes
)
