-- name: meta_last_revocation :one
-- returns: last_revocation i64
SELECT last_revocation
  FROM keyline_meta
 WHERE id = 1
