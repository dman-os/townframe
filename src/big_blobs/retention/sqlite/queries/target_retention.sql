-- name: target_retention :many
-- param: doc_id String
-- returns: digest String, length_octets i64
SELECT digest
     , length_octets
  FROM big_blobs_retention
 WHERE doc_id = :doc_id
   AND plaintext IS NOT NULL
 ORDER BY digest;
