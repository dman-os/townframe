-- name: mat_deadlines_clear :exec
-- param: partition_incarnation i64
DELETE FROM wflow_mat_deadlines
 WHERE partition_incarnation = :partition_incarnation
