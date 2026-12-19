-- name: smoke_tables :one
-- returns: tables i64
SELECT count(*) AS tables
  FROM sqlite_schema
 WHERE name = 'smoke'
