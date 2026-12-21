-- name: put_anchor_binding :exec
-- param: binding String
-- param: until_ms i64
-- param: host Vec<u8>
-- param: allowance Vec<u8>
-- param: request_id Vec<u8>
-- param: intent String
-- param: previous Option<String>
UPDATE big_cabinet_anchor_intents
   SET binding = :binding
     , until_ms = :until_ms
 WHERE host = :host
   AND allowance = :allowance
   AND request_id = :request_id
   AND intent = :intent
   AND binding IS :previous;
