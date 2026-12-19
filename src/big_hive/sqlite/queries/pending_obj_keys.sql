-- name: pending_obj_keys :many
-- param: part_key Vec<u8>
-- returns: obj_key Vec<u8>
SELECT obj_key
  FROM big_automata_pending
 WHERE part_key = :part_key
