-- name: move_content_key_ref :exec
-- param: content_ref Vec<u8>
-- param: doc_id Vec<u8>
-- param: from_content_ref Vec<u8>
UPDATE kh_content_key
   SET content_ref = :content_ref
 WHERE doc_id = :doc_id
   AND content_ref = :from_content_ref
