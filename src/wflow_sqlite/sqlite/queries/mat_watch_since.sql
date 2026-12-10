-- name: mat_watch_since :many
-- param: partition_incarnation i64
-- param: after_rev i64
-- param: limit i64
-- returns: rev i64, lsn i64, job_key String, kind i64
SELECT rev
     , lsn
     , job_key
     , kind
  FROM wflow_mat_watch
 WHERE partition_incarnation = :partition_incarnation
   AND rev > :after_rev
 ORDER BY rev ASC
 LIMIT :limit
