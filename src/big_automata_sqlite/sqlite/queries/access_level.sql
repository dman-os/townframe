-- name: access_level :optional
-- param: principal Vec<u8>
-- param: part_key Vec<u8>
-- returns: level Option<i64>
SELECT a.level AS level
  FROM big_automata_parts AS p
  LEFT JOIN big_automata_access AS a
    ON a.part_key = p.part_key
   AND a.principal = :principal
 WHERE p.part_key = :part_key
