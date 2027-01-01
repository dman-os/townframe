-- name: listed_among :many
-- param: docs String
-- param: drawer Vec<u8>
-- returns: doc_id String
SELECT entry.target AS doc_id
  FROM json_each(:docs) AS asked
  JOIN big_cabinet_roster_entries AS entry
    ON entry.target = asked.value
  JOIN big_cabinet_drawer_roster_docs AS roster
    ON roster.source = entry.source
 WHERE roster.drawer = :drawer
   AND roster.active = 1
   AND entry.datum_tag = 'org.example.daybook.drawer.docEntry'
 GROUP BY entry.target
HAVING MAX(entry.listed) = 1
   AND MAX(entry.removed) = 0;
