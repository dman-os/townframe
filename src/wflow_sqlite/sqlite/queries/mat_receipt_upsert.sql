-- name: mat_receipt_upsert :exec
-- param: partition_incarnation i64
-- param: job_key String
-- param: retained_until_ms i64
-- param: receipt_json String
INSERT INTO wflow_mat_receipts (
      partition_incarnation
    , job_key
    , retained_until_ms
    , receipt_json
)
VALUES (
      :partition_incarnation
    , :job_key
    , :retained_until_ms
    , :receipt_json
)
ON CONFLICT (partition_incarnation, job_key) DO UPDATE
   SET retained_until_ms = excluded.retained_until_ms
     , receipt_json      = excluded.receipt_json
