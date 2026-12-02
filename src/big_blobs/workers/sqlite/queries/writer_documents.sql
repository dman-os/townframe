-- name: writer_documents :many
-- param: document Option<String>
-- returns: document String, inventory bool
SELECT inventory_id AS document
     , 1 AS inventory
  FROM big_blobs_writer_targets
 WHERE :document IS NULL OR doc_id = :document
 UNION
SELECT inventory_id AS document
     , 1 AS inventory
  FROM big_blobs_writer_effects
 WHERE :document IS NULL
 UNION
SELECT inventory_id AS document
     , 1 AS inventory
  FROM big_blobs_inventory_registry
 WHERE :document IS NULL OR inventory_id = :document;
