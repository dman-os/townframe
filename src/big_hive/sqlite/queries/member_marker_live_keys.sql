-- name: member_marker_live_keys :many
-- param: namespace_id i64
-- param: part_key Vec<u8>
-- returns: obj_key Vec<u8>
SELECT obj_key
  FROM big_automata_members
 WHERE namespace_id = :namespace_id
   AND part_key = :part_key
   AND live = 1
