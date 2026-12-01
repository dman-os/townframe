-- name: copy_deks_to_individual :exec
-- param: to_individual Vec<u8>
-- param: from_individual Vec<u8>
INSERT INTO kh_dek
SELECT :to_individual
     , dek_id
     , dek_version
     , algorithm
     , nonce
     , wrapped_dek
     , kek_version
  FROM kh_dek
 WHERE individual_id = :from_individual
