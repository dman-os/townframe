-- name: put_envelope :exec
-- param: service String
-- param: name String
-- param: envelope Vec<u8>
INSERT INTO kek_secret (service, name, envelope)
VALUES (:service, :name, :envelope)
    ON CONFLICT (service, name) DO UPDATE SET envelope = excluded.envelope
