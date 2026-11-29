-- name: declare_principal :exec
-- param: principal Vec<u8>
-- param: state i64
INSERT INTO hive_declared (principal, state)
VALUES (:principal, :state)
    ON CONFLICT (principal) DO NOTHING
