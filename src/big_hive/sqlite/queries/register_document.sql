-- name: register_document :one
-- param: keyhive_doc Vec<u8>
-- returns: doc_id i64
INSERT INTO hive_document (keyhive_doc)
VALUES (:keyhive_doc)
    ON CONFLICT (keyhive_doc) DO UPDATE
   SET keyhive_doc = excluded.keyhive_doc
RETURNING doc_id
