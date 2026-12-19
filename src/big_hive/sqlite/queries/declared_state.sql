-- name: declared_state :optional
-- param: principal Vec<u8>
-- returns: state i64
SELECT state
  FROM hive_declared
 WHERE principal = :principal
