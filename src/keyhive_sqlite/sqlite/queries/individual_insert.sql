-- name: individual_insert :exec
-- param: individual_id Vec<u8>
INSERT INTO kh_individual
     ( individual_id
     )
VALUES (:individual_id)
ON CONFLICT DO NOTHING
