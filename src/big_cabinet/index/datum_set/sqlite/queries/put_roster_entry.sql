-- name: put_roster_entry :exec
-- param: source String
-- param: datum_tag String
-- param: target String
-- param: listed i64
-- param: removed i64
-- param: added_by Option<String>
INSERT INTO big_cabinet_roster_entries (source, datum_tag, target, listed, removed, added_by)
VALUES (:source, :datum_tag, :target, :listed, :removed, :added_by)
ON CONFLICT (source, datum_tag, target)
DO UPDATE SET listed = excluded.listed
            , removed = excluded.removed
            , added_by = CASE
                WHEN excluded.listed = 1 AND big_cabinet_roster_entries.listed = 0 THEN excluded.added_by
                WHEN excluded.listed = 1 THEN COALESCE(big_cabinet_roster_entries.added_by, excluded.added_by)
                ELSE big_cabinet_roster_entries.added_by
              END
    WHERE listed <> excluded.listed
       OR removed <> excluded.removed
       OR (added_by IS NULL AND excluded.added_by IS NOT NULL AND excluded.listed = 1);
