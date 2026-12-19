-- name: documents :many
-- returns: doc_id i64, keyhive_doc Vec<u8>, individual_id Vec<u8>
SELECT doc_id
     , keyhive_doc
     , individual_id
  FROM hive_document
 ORDER BY doc_id
