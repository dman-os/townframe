-- name: snap_meta_upsert :exec
-- param: partition_incarnation i64
-- param: next_id i64
INSERT INTO wflow_snap_meta (
      partition_incarnation
    , next_id
)
VALUES (
      :partition_incarnation
    , :next_id
)
ON CONFLICT (partition_incarnation) DO UPDATE
   SET next_id = excluded.next_id
