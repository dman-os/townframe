-- name: insert_secret_if_absent :exec
-- param: name String
-- param: bytes Vec<u8>
INSERT OR IGNORE INTO secret (name, bytes)
VALUES (:name, :bytes)
