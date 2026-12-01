-- name: smoke_value :one
-- param: k String
-- returns: v Vec<u8>
SELECT v
  FROM smoke
 WHERE k = :k
