-- name: drawers_listing :many
-- param: doc_id String
-- returns: drawer_id String
SELECT drawer_id
  FROM big_blobs_drawer_docs
 WHERE doc_id = :doc_id;
