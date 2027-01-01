-- name: listing_state :optional
-- param: drawer Vec<u8>
-- param: datum_tag String
-- param: target String
-- returns: listed i64, removed i64
SELECT MAX(entry.listed) AS listed
     , MAX(entry.removed) AS removed
  FROM big_cabinet_roster_entries AS entry
  JOIN big_cabinet_drawer_roster_docs AS roster
    ON roster.source = entry.source
 WHERE roster.drawer = :drawer
   AND roster.active = 1
   AND entry.datum_tag = :datum_tag
   AND entry.target = :target
 GROUP BY entry.target;
