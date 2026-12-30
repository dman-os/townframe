-- name: delete_roster_entry :exec
-- param: source String
-- param: datum_tag String
-- param: target String
DELETE FROM big_cabinet_roster_entries
 WHERE source = :source
   AND datum_tag = :datum_tag
   AND target = :target;
