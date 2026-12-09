-- name: mat_jobs_clear :exec
-- param: partition_incarnation i64
DELETE FROM wflow_mat_jobs
 WHERE partition_incarnation = :partition_incarnation
