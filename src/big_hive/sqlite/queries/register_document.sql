-- name: register_document :one
-- param: doc_id i64
-- param: keyhive_doc Vec<u8>
-- returns: doc_id i64
INSERT INTO hive_document (doc_id, keyhive_doc)
VALUES (:doc_id, :keyhive_doc)
    ON CONFLICT (keyhive_doc) DO UPDATE
   SET keyhive_doc = excluded.keyhive_doc
RETURNING doc_id
