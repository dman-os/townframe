-- name: snap_gc_delete :exec
-- param: partition_incarnation i64
-- param: cutoff i64
-- param: active_ref Option<String>
DELETE FROM wflow_snap_blobs
 WHERE partition_incarnation = :partition_incarnation
   AND cut_lsn < :cutoff
   AND (:active_ref IS NULL OR snap_ref != :active_ref)
