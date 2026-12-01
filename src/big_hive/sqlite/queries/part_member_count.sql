-- name: part_member_count :one
-- param: part_key Vec<u8>
-- returns: members i64
SELECT count(*) AS members
  FROM big_automata_members
 WHERE part_key = :part_key
