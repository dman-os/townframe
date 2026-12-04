-- name: namespace_id :one
-- param: name String
-- returns: namespace_id i64
SELECT namespace_id
  FROM big_automata_namespaces
 WHERE name = :name
