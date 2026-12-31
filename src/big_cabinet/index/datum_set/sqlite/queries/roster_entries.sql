-- name: roster_entries :many
-- param: source String
-- returns: datum_tag String, target String, listed i64, removed i64
SELECT datum_tag
     , target
     , listed
     , removed
  FROM big_cabinet_roster_entries
 WHERE source = :source
   AND (listed = 1 OR removed = 1);
