-- name: learned_key_put :exec
-- param: individual_id Vec<u8>
-- param: doc_id Vec<u8>
-- param: content_ref Vec<u8>
-- param: sealed Vec<u8>
-- param: nonce Vec<u8>
-- param: dek_id String
-- param: dek_version i64
INSERT INTO kh_learned_key
     ( individual_id
     , doc_id
     , content_ref
     , sealed
     , nonce
     , dek_id
     , dek_version
     )
VALUES (:individual_id, :doc_id, :content_ref, :sealed, :nonce, :dek_id, :dek_version)
ON CONFLICT DO NOTHING
