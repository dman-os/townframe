-- name: part_row :optional
-- param: namespace_id i64
-- param: part_key Vec<u8>
-- returns: latest_cursor i64, generation Vec<u8>
SELECT latest_cursor
     , generation
  FROM big_automata_parts
 WHERE namespace_id = :namespace_id
   AND part_key = :part_key
