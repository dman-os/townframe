-- name: dek_count_of_content_key :one
-- returns: deks i64
SELECT count(*) AS deks
  FROM kh_dek
 WHERE dek_id = 'content_key'
