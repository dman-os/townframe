-- name: part_member_changes :one
-- param: namespace_id i64
-- param: part_key Vec<u8>
-- param: since i64
-- returns: count i64
SELECT COUNT(*) AS count
  FROM big_automata_members
 WHERE namespace_id = :namespace_id
   AND part_key = :part_key
   AND rev > :since
