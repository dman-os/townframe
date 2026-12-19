-- name: delete_drawer_doc :exec
-- param: drawer_id String
-- param: doc_id String
DELETE FROM big_blobs_drawer_docs
 WHERE drawer_id = :drawer_id
   AND doc_id = :doc_id;
