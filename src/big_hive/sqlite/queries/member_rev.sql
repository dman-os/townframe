-- name: member_rev :one
-- param: part_key Vec<u8>
-- param: obj_key Vec<u8>
-- returns: rev i64
SELECT rev
  FROM big_automata_members
 WHERE part_key = :part_key
   AND obj_key = :obj_key
