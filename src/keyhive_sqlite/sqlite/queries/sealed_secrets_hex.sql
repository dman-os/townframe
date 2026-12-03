-- name: sealed_secrets_hex :one
-- returns: sealed String
SELECT group_concat(hex(sealed)) AS sealed
  FROM kh_key_pair
