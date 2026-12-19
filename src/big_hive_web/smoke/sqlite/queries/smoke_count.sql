-- name: smoke_count :one
-- returns: rows i64
SELECT count(*) AS rows
  FROM smoke
