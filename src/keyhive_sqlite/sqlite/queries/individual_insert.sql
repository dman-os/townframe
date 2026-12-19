-- name: individual_insert :exec
-- param: individual_id Vec<u8>
INSERT OR IGNORE INTO kh_individual
     ( individual_id
     )
VALUES (:individual_id)
