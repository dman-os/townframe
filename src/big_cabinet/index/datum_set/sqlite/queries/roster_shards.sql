-- name: roster_shards :many
-- param: source String
-- returns: target String
SELECT target
  FROM big_cabinet_roster_shards
 WHERE source = :source;
