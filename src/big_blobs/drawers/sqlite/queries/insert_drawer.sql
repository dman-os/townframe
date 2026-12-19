-- name: insert_drawer :exec
-- param: drawer_id String
INSERT OR IGNORE INTO big_blobs_drawers (drawer_id)
VALUES (:drawer_id);
