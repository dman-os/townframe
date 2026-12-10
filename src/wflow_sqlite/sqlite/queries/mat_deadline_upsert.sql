-- name: mat_deadline_upsert :exec
-- param: partition_incarnation i64
-- param: job_key String
-- param: kind i64
-- param: step_index i64
-- param: fire_at_ms i64
INSERT INTO wflow_mat_deadlines (
      partition_incarnation
    , job_key
    , kind
    , step_index
    , fire_at_ms
)
VALUES (
      :partition_incarnation
    , :job_key
    , :kind
    , :step_index
    , :fire_at_ms
)
ON CONFLICT (partition_incarnation, job_key) DO UPDATE
   SET kind       = excluded.kind
     , step_index = excluded.step_index
     , fire_at_ms = excluded.fire_at_ms
