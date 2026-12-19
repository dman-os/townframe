-- name: register_document :one
-- param: doc_id i64
-- param: keyhive_doc Vec<u8>
-- param: individual_id Vec<u8>
-- returns: doc_id i64
INSERT INTO hive_document (doc_id, keyhive_doc, individual_id)
VALUES (:doc_id, :keyhive_doc, :individual_id)
    ON CONFLICT (keyhive_doc, individual_id) DO UPDATE
   SET keyhive_doc = excluded.keyhive_doc
RETURNING doc_id
