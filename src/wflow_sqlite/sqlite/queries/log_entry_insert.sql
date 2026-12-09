-- name: log_entry_insert :exec
-- param: partition_incarnation i64
-- param: lsn i64
-- param: bytes Vec<u8>
INSERT INTO wflow_log_entries (
      partition_incarnation
    , lsn
    , bytes
)
VALUES (
      :partition_incarnation
    , :lsn
    , :bytes
)
