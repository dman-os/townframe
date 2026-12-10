-- name: snap_pointer_get :optional
-- param: partition_incarnation i64
-- returns: cut_lsn i64, snap_ref String
SELECT cut_lsn
     , snap_ref
  FROM wflow_snap_pointers
 WHERE partition_incarnation = :partition_incarnation
