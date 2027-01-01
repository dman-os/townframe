-- name: stamp_roster_entries :exec
-- param: targets String
UPDATE big_cabinet_roster_entries
   SET position = stamped.position
  FROM (
    SELECT rowid AS entry
         , (SELECT MAX(position) FROM big_cabinet_roster_entries)
           + DENSE_RANK() OVER (ORDER BY target, datum_tag) AS position
      FROM big_cabinet_roster_entries
     WHERE target IN (SELECT value FROM json_each(:targets))
  ) AS stamped
 WHERE big_cabinet_roster_entries.rowid = stamped.entry;
