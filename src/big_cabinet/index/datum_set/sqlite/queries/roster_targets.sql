-- name: roster_targets :many
-- param: sources String
-- returns: datum_tag String, target String
SELECT DISTINCT datum_tag
     , target
  FROM big_cabinet_roster_entries
 WHERE source IN (SELECT value FROM json_each(:sources));
