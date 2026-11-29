-- name: declared_set_state :exec
-- param: state i64
-- param: principal Vec<u8>
UPDATE hive_declared
   SET state = :state
 WHERE principal = :principal
   AND state <> 3
