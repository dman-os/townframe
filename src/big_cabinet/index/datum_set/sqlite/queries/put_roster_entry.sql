-- name: put_roster_entry :exec
-- param: source String
-- param: datum_tag String
-- param: target String
-- param: access String
INSERT INTO big_cabinet_roster_entries (source, datum_tag, target, access)
VALUES (:source, :datum_tag, :target, :access)
ON CONFLICT (source, datum_tag, target) DO UPDATE
   SET access = excluded.access;
