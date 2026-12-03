-- name: member_rev :one
-- param: namespace_id i64
-- param: part_key Vec<u8>
-- param: obj_key Vec<u8>
-- returns: rev i64
SELECT rev
  FROM big_automata_members
 WHERE namespace_id = :namespace_id
   AND part_key = :part_key
   AND obj_key = :obj_key
