-- name: drawer_known :many
-- param: drawer_id String
-- returns: marker i64
SELECT 1 AS marker
  FROM big_blobs_drawers
 WHERE drawer_id = :drawer_id;
