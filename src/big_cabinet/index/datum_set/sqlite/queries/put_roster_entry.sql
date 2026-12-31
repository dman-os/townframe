-- name: put_roster_entry :exec
-- param: source String
-- param: datum_tag String
-- param: target String
INSERT INTO big_cabinet_roster_entries (source, datum_tag, target)
VALUES (:source, :datum_tag, :target)
ON CONFLICT (source, datum_tag, target) DO NOTHING;
