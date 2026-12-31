-- name: put_roster_entry :exec
-- param: source String
-- param: datum_tag String
-- param: target String
-- param: listed i64
-- param: removed i64
INSERT INTO big_cabinet_roster_entries (source, datum_tag, target, listed, removed)
VALUES (:source, :datum_tag, :target, :listed, :removed)
ON CONFLICT (source, datum_tag, target)
DO UPDATE SET listed = excluded.listed, removed = excluded.removed
    WHERE listed <> excluded.listed
       OR removed <> excluded.removed;
