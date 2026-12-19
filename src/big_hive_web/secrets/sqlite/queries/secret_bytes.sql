-- name: secret_bytes :one
-- param: name String
-- returns: bytes Vec<u8>
SELECT bytes
  FROM secret
 WHERE name = :name
