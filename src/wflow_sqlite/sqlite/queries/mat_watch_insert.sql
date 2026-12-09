-- name: mat_watch_insert :exec
-- param: partition_incarnation i64
-- param: rev i64
-- param: lsn i64
-- param: job_key String
-- param: kind i64
INSERT INTO wflow_mat_watch (
      partition_incarnation
    , rev
    , lsn
    , job_key
    , kind
)
VALUES (
      :partition_incarnation
    , :rev
    , :lsn
    , :job_key
    , :kind
)
