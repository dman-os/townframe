-- name: part_member_count :one
-- param: namespace_id i64
-- param: part_key Vec<u8>
-- returns: members i64
SELECT count(*) AS members
  FROM big_automata_members
 WHERE namespace_id = :namespace_id
   AND part_key = :part_key
