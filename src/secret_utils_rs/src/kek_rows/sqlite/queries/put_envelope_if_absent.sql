-- name: put_envelope_if_absent :exec
-- param: service String
-- param: name String
-- param: envelope Vec<u8>
INSERT OR IGNORE INTO kek_secret (service, name, envelope)
VALUES (:service, :name, :envelope)
