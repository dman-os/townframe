-- name: roster_entries :many
-- param: source String
-- returns: datum_tag String, target String, access String
SELECT datum_tag
     , target
     , access
  FROM big_cabinet_roster_entries
 WHERE source = :source;
