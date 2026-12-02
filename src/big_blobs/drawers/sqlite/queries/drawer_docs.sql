-- name: drawer_docs :many
-- param: drawer_id String
-- returns: doc_id String
SELECT doc_id
  FROM big_blobs_drawer_docs
 WHERE drawer_id = :drawer_id
 ORDER BY doc_id;
