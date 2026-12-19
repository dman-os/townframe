-- name: delete_envelope :exec
-- param: service String
-- param: name String
DELETE FROM kek_secret
 WHERE service = :service
   AND name = :name
