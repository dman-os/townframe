-- name: key_pair_publics :many
-- returns: individual_id Vec<u8>, public_key Vec<u8>
SELECT individual_id
     , public_key
  FROM kh_key_pair
