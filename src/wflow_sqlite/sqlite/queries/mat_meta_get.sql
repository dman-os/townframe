-- name: mat_meta_get :optional
-- param: partition_incarnation i64
-- returns: applied_lsn i64, next_incarnation i64, rev i64
SELECT applied_lsn
     , next_incarnation
     , rev
  FROM wflow_mat_meta
 WHERE partition_incarnation = :partition_incarnation
