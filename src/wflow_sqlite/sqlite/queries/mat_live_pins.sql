-- name: mat_live_pins :many
-- param: partition_incarnation i64
-- returns: wflow_key String, target_pin Option<String>, cnt i64
SELECT wflow_key
     , target_pin
     , COUNT(*) AS cnt
  FROM wflow_mat_jobs
 WHERE partition_incarnation = :partition_incarnation
 GROUP BY wflow_key
     , target_pin
 ORDER BY wflow_key ASC
     , target_pin ASC
