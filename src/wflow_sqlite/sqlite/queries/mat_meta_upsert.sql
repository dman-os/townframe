-- name: mat_meta_upsert :exec
-- param: partition_incarnation i64
-- param: applied_lsn i64
-- param: next_incarnation i64
-- param: rev i64
INSERT INTO wflow_mat_meta (
      partition_incarnation
    , applied_lsn
    , next_incarnation
    , rev
)
VALUES (
      :partition_incarnation
    , :applied_lsn
    , :next_incarnation
    , :rev
)
ON CONFLICT (partition_incarnation) DO UPDATE
   SET applied_lsn      = excluded.applied_lsn
     , next_incarnation = excluded.next_incarnation
     , rev              = excluded.rev
