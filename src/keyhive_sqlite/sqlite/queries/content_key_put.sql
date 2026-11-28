-- name: content_key_put :exec
-- param: identity_id Vec<u8>
-- param: doc_id Vec<u8>
-- param: content_ref Vec<u8>
-- param: sealed Vec<u8>
-- param: nonce Vec<u8>
-- param: dek_id String
-- param: dek_version i64
INSERT OR IGNORE INTO kh_content_key
     ( identity_id
     , doc_id
     , content_ref
     , sealed
     , nonce
     , dek_id
     , dek_version
     )
VALUES (:identity_id, :doc_id, :content_ref, :sealed, :nonce, :dek_id, :dek_version)
