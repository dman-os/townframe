-- name: set_position :exec
-- param: position i64
INSERT INTO big_cabinet_listing_cursor (id, position)
VALUES (0, :position)
ON CONFLICT (id) DO UPDATE SET position = excluded.position;
