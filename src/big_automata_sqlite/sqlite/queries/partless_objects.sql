-- name: partless_objects :many
-- param: namespace_id i64
-- param: after_key Vec<u8>
-- param: limit i64
-- returns: obj_key Vec<u8>
SELECT obj_key
  FROM big_automata_objs
 WHERE part_count = 0
   AND namespace_id = :namespace_id
   AND obj_key > :after_key
 ORDER BY obj_key
 LIMIT :limit
