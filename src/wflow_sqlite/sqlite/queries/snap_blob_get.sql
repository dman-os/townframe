-- name: snap_blob_get :optional
-- param: partition_incarnation i64
-- param: snap_ref String
-- returns: cut_lsn i64, bytes Vec<u8>
SELECT cut_lsn
     , bytes
  FROM wflow_snap_blobs
 WHERE partition_incarnation = :partition_incarnation
   AND snap_ref = :snap_ref
