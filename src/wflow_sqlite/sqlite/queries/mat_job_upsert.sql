-- name: mat_job_upsert :exec
-- param: partition_incarnation i64
-- param: job_key String
-- param: wflow_key String
-- param: target_pin Option<String>
-- param: job_json String
INSERT INTO wflow_mat_jobs (
      partition_incarnation
    , job_key
    , wflow_key
    , target_pin
    , job_json
)
VALUES (
      :partition_incarnation
    , :job_key
    , :wflow_key
    , :target_pin
    , :job_json
)
ON CONFLICT (partition_incarnation, job_key) DO UPDATE
   SET wflow_key  = excluded.wflow_key
     , target_pin = excluded.target_pin
     , job_json   = excluded.job_json
