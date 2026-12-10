-- name: mat_receipts_clear :exec
-- param: partition_incarnation i64
DELETE FROM wflow_mat_receipts
 WHERE partition_incarnation = :partition_incarnation
