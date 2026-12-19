-- name: insert_drawer_doc :exec
-- param: drawer_id String
-- param: doc_id String
INSERT OR IGNORE INTO big_blobs_drawer_docs (drawer_id, doc_id)
VALUES (:drawer_id, :doc_id);
