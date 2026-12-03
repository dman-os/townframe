-- name: deks_at_kek_version :one
-- param: individual_id Vec<u8>
-- param: kek_version i64
-- returns: deks i64
SELECT count(*) AS deks
  FROM kh_dek
 WHERE individual_id = :individual_id
   AND kek_version = :kek_version
