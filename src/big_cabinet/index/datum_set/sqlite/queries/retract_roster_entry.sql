-- name: retract_roster_entry :exec
-- param: source String
-- param: datum_tag String
-- param: target String
UPDATE big_cabinet_roster_entries
   SET listed = 0
     , removed = 0
     , added_by = NULL
 WHERE source = :source
   AND datum_tag = :datum_tag
   AND target = :target
   AND (listed = 1 OR removed = 1);
