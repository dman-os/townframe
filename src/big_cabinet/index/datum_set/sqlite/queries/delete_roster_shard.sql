-- name: delete_roster_shard :exec
-- param: source String
-- param: target String
DELETE FROM big_cabinet_roster_shards
 WHERE source = :source
   AND target = :target;
