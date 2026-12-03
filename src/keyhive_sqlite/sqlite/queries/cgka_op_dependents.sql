-- name: cgka_op_dependents :many
-- param: doc_id Vec<u8>
-- param: predecessor Vec<u8>
-- returns: digest Vec<u8>
SELECT digest
  FROM kh_cgka_op_pred
 WHERE doc_id = :doc_id
   AND predecessor = :predecessor
