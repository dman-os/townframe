-- name: listed_docs :many
-- param: drawer Vec<u8>
-- returns: doc_id String
SELECT entry.target AS doc_id
  FROM big_cabinet_drawer_roster_docs AS roster
  JOIN big_cabinet_roster_entries AS entry
    ON entry.source = roster.source
 WHERE roster.drawer = :drawer
   AND roster.active = 1
   AND entry.datum_tag = 'org.example.daybook.drawer.docEntry'
 GROUP BY entry.target
HAVING MAX(entry.listed) = 1
   AND MAX(entry.removed) = 0;
