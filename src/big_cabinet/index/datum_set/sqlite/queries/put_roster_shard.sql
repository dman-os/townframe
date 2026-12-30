-- name: put_roster_shard :exec
-- param: source String
-- param: target String
INSERT INTO big_cabinet_roster_shards (source, target)
VALUES (:source, :target)
ON CONFLICT (source, target) DO NOTHING;
