-- name: members_restamped_since :one
-- param: rev i64
-- returns: restamped i64
SELECT count(*) AS restamped
  FROM big_automata_members
 WHERE rev > :rev
