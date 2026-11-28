-- name: identities :many
-- returns: identity_id Vec<u8>
SELECT identity_id
  FROM kh_identity
 ORDER BY identity_id
