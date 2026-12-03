-- name: pending_member_count :one
-- param: part_key Vec<u8>
-- returns: pending i64
SELECT count(*) AS pending
  FROM big_automata_pending
 WHERE part_key = :part_key
