-- name: roster_removals :many
-- param: source String
-- returns: target String
SELECT target
  FROM big_cabinet_roster_removals
 WHERE source = :source;
