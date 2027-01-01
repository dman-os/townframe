-- name: listing_page :many
-- param: removed i64
-- param: drawer Vec<u8>
-- param: after i64
-- param: limit i64
-- returns: datum_tag String, target String, position i64, present i64, added_by Option<String>
SELECT entry.datum_tag
     , entry.target
     , MAX(entry.position) AS position
     , MAX(entry.listed * roster.active) = 1
       AND MAX(entry.removed * roster.active) = :removed AS present
     , MIN(CASE WHEN entry.listed * roster.active = 1 THEN entry.added_by END) AS added_by
  FROM big_cabinet_drawer_roster_docs AS roster
  JOIN big_cabinet_roster_entries AS entry
    ON entry.source = roster.source
 WHERE roster.drawer = :drawer
   AND entry.position > :after
 GROUP BY entry.datum_tag, entry.target
HAVING present
    OR :after > 0
 ORDER BY position
 LIMIT :limit;
