-- name: put_roster_removal :exec
-- param: source String
-- param: slot String
-- param: target String
INSERT INTO big_cabinet_roster_removals (source, slot, target)
VALUES (:source, :slot, :target)
ON CONFLICT (source, slot) DO NOTHING;
