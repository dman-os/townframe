-- name: insert_smoke :exec
-- param: k String
-- param: v Vec<u8>
INSERT INTO smoke (k, v)
VALUES (:k, :v)
