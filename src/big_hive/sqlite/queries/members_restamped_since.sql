-- name: members_restamped_since :one
-- param: namespace_id i64
-- param: rev i64
-- returns: restamped i64
SELECT count(*) AS restamped
  FROM big_automata_members
 WHERE namespace_id = :namespace_id
   AND rev > :rev
