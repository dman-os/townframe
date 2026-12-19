-- name: freeze_individual :exec
-- param: individual_id Vec<u8>
INSERT INTO hive_frozen_individual (individual_id)
VALUES (:individual_id)
    ON CONFLICT (individual_id) DO NOTHING
