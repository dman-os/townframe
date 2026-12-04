-- name: pending_member_count :one
-- param: namespace_id i64
-- param: part_key Vec<u8>
-- returns: pending i64
SELECT count(*) AS pending
  FROM big_automata_pending
 WHERE namespace_id = :namespace_id
   AND part_key = :part_key
