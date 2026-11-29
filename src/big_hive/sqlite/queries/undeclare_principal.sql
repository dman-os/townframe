-- name: undeclare_principal :exec
-- param: principal Vec<u8>
DELETE FROM hive_declared
 WHERE principal = :principal
