-- name: held_outside_inventories :many
-- param: digest String
-- returns: held i64
SELECT 1 AS held
  FROM big_blobs_byte_owners
 WHERE digest = :digest
   AND owner NOT LIKE 'inventory:%'
 LIMIT 1
