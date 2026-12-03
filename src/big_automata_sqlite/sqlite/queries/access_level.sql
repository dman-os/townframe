-- name: access_level :optional
-- param: principal Vec<u8>
-- param: namespace String
-- param: part_key Vec<u8>
-- returns: level Option<i64>
SELECT a.level AS level
  FROM big_automata_namespaces AS n
  JOIN big_automata_parts AS p
    ON p.namespace_id = n.namespace_id
  LEFT JOIN big_automata_access AS a
    ON a.namespace_id = p.namespace_id
   AND a.part_key = p.part_key
   AND a.principal = :principal
 WHERE n.name = :namespace
   AND p.part_key = :part_key
