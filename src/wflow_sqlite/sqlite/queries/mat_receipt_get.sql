-- name: mat_receipt_get :optional
-- param: partition_incarnation i64
-- param: job_key String
-- returns: receipt_json String
SELECT receipt_json
  FROM wflow_mat_receipts
 WHERE partition_incarnation = :partition_incarnation
   AND job_key = :job_key
