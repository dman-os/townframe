-- name: part_count :one
-- returns: parts i64
SELECT count(*) AS parts
  FROM sedimentree_parts
