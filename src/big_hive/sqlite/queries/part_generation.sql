-- name: part_generation :optional
-- param: namespace_id i64
-- param: part_key Vec<u8>
-- returns: generation Vec<u8>
SELECT generation
  FROM big_automata_parts
 WHERE namespace_id = :namespace_id
   AND part_key = :part_key
