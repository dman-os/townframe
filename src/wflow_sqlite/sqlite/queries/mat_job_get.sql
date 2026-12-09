-- name: mat_job_get :optional
-- param: partition_incarnation i64
-- param: job_key String
-- returns: job_json String
SELECT job_json
  FROM wflow_mat_jobs
 WHERE partition_incarnation = :partition_incarnation
   AND job_key = :job_key
