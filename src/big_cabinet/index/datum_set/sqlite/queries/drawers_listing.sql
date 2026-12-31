-- name: drawers_listing :many
-- param: doc_id String
-- returns: drawer Vec<u8>
SELECT roster.drawer
  FROM big_cabinet_roster_entries AS entry
  JOIN big_cabinet_drawer_roster_docs AS roster
    ON roster.source = entry.source
 WHERE entry.target = :doc_id
   AND entry.datum_tag = 'org.example.daybook.drawer.docEntry'
   AND roster.active = 1
 GROUP BY roster.drawer
HAVING MAX(entry.listed) = 1
   AND MAX(entry.removed) = 0
 ORDER BY roster.drawer;
