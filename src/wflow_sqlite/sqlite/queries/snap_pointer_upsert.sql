-- name: snap_pointer_upsert :exec
-- param: partition_incarnation i64
-- param: cut_lsn i64
-- param: snap_ref String
INSERT INTO wflow_snap_pointers (
      partition_incarnation
    , cut_lsn
    , snap_ref
)
VALUES (
      :partition_incarnation
    , :cut_lsn
    , :snap_ref
)
ON CONFLICT (partition_incarnation) DO UPDATE
   SET cut_lsn  = excluded.cut_lsn
     , snap_ref = excluded.snap_ref
