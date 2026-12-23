-- name: put_anchor_intent :exec
-- param: host Vec<u8>
-- param: allowance Vec<u8>
-- param: request_id Vec<u8>
-- param: intent String
INSERT INTO big_cabinet_anchor_intents (host, allowance, request_id, intent)
VALUES (:host, :allowance, :request_id, :intent)
    ON CONFLICT (host, allowance, request_id) DO NOTHING;
