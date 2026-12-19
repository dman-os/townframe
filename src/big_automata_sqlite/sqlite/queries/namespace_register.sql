-- name: namespace_register :exec
-- param: name String
-- param: served i64
INSERT INTO big_automata_namespaces (name, served)
VALUES (:name, :served)
ON CONFLICT (name) DO UPDATE SET served = excluded.served
