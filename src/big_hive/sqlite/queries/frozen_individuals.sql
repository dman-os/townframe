-- name: frozen_individuals :many
-- returns: individual_id Vec<u8>
SELECT individual_id
  FROM hive_frozen_individual
 ORDER BY individual_id
