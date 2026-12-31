-- name: rostered_among :many
-- param: docs String
-- returns: doc_id String
SELECT DISTINCT entry.target AS doc_id
  FROM json_each(:docs) AS asked
  JOIN big_cabinet_roster_entries AS entry
    ON entry.target = asked.value
  JOIN big_cabinet_drawer_roster_docs AS roster
    ON roster.source = entry.source
 WHERE entry.datum_tag = 'org.example.daybook.drawer.docEntry'
   AND entry.listed = 1
   AND roster.active = 1;
