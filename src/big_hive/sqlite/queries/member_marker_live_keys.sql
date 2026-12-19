-- name: member_marker_live_keys :many
-- param: part_key Vec<u8>
-- returns: obj_key Vec<u8>
SELECT obj_key
  FROM big_automata_members
 WHERE part_key = :part_key
   AND live = 1
