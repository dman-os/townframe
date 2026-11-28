-- name: identity_insert :exec
-- param: identity_id Vec<u8>
INSERT OR IGNORE INTO kh_identity
     ( identity_id
     )
VALUES (:identity_id)
