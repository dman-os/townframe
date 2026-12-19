-- name: meta_next_seq :one
-- returns: next_seq i64
SELECT next_seq
  FROM keyline_meta
 WHERE id = 1
