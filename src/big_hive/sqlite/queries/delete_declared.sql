-- name: delete_declared :exec
-- param: principal Vec<u8>
DELETE FROM hive_declared
 WHERE principal = :principal
   AND state = 3
