-- name: data_table_names :many
-- returns: name String
SELECT name
  FROM sqlite_master
 WHERE type = 'table'
   AND name NOT LIKE '%migrations%'
   AND name NOT LIKE 'sqlite_%'
 ORDER BY name
