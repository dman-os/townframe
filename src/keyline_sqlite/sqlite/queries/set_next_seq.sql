-- name: set_next_seq :exec
-- param: next_seq i64
UPDATE keyline_meta
   SET next_seq = :next_seq
 WHERE id = 1
