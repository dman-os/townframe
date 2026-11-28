-- name: individuals_registered :many
-- returns: individual_id Vec<u8>
SELECT individual_id
  FROM kh_individual
 ORDER BY individual_id
