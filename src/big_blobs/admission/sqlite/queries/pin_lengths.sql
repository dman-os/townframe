-- name: pin_lengths :many
-- param: inventory_id String
-- param: maximum i64
-- returns: digest String, length_octets i64
SELECT digest
     , length_octets
  FROM big_blobs_admission_pairs
 WHERE inventory_id = :inventory_id
   AND length_octets IS NOT NULL
 LIMIT :maximum;
