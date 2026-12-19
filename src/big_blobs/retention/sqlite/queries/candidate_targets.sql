-- name: candidate_targets :many
-- param: doc_id String
-- returns: drawer_id String, name String, doc_id String
SELECT inventory.drawer_id
     , inventory.name
     , inventory.doc_id
  FROM big_blobs_drawer_docs AS member
  JOIN big_blobs_drawer_inventories AS inventory USING (drawer_id)
 WHERE member.doc_id = :doc_id
 UNION
SELECT drawer_id
     , name
     , inventory_id
  FROM big_blobs_writer_targets
 WHERE doc_id = :doc_id;
