-- name: upsert_drawer_inventory :exec
-- param: drawer_id String
-- param: name String
-- param: doc_id String
INSERT INTO big_blobs_drawer_inventories (drawer_id, name, doc_id)
VALUES (:drawer_id, :name, :doc_id)
ON CONFLICT (drawer_id, name) DO UPDATE SET doc_id = excluded.doc_id;
