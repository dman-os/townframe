-- name: snap_meta_get :optional
-- param: partition_incarnation i64
-- returns: next_id i64
SELECT next_id
  FROM wflow_snap_meta
 WHERE partition_incarnation = :partition_incarnation
