-- name: put_access_position :exec
-- param: position i64
INSERT INTO big_cabinet_datum_set_access (
    id
    , position
) VALUES (
    0
    , :position
)
ON CONFLICT (id) DO UPDATE SET position = excluded.position;
