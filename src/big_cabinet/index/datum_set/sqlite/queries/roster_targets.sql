-- name: roster_targets :many
-- param: sources String
-- returns: doc_id String
SELECT DISTINCT target AS doc_id
  FROM big_cabinet_roster_entries
 WHERE source IN (SELECT value FROM json_each(:sources))
   AND datum_tag = 'org.example.daybook.drawer.docEntry';
