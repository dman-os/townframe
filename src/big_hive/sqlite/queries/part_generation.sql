-- name: part_generation :optional
-- param: part_key Vec<u8>
-- returns: generation Vec<u8>
SELECT generation
  FROM big_automata_parts
 WHERE part_key = :part_key
