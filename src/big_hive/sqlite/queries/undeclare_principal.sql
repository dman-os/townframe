-- name: undeclare_principal :exec
-- param: principal Vec<u8>
-- The part is retiring: unserved at once, its membership and then its row removed by the worker.
UPDATE hive_declared
   SET state = 3
 WHERE principal = :principal
