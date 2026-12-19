-- name: drawers :many
-- returns: drawer_id String
SELECT drawer_id
  FROM big_blobs_drawers
 ORDER BY drawer_id;
