-- name: part_latest_cursor :optional
-- param: namespace_id i64
-- param: part_key Vec<u8>
-- returns: latest_cursor i64
SELECT latest_cursor
  FROM big_automata_parts
 WHERE namespace_id = :namespace_id
   AND part_key = :part_key
