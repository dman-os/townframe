-- name: mat_jobs_all :many
-- param: partition_incarnation i64
-- returns: job_key String, job_json String
SELECT job_key
     , job_json
  FROM wflow_mat_jobs
 WHERE partition_incarnation = :partition_incarnation
 ORDER BY job_key ASC
