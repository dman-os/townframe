-- name: individual_delete :exec
-- param: individual_id Vec<u8>
DELETE FROM kh_individual
 WHERE individual_id = :individual_id
