-- name: anchor_intent :optional
-- param: host Vec<u8>
-- param: allowance Vec<u8>
-- param: request_id Vec<u8>
-- returns: intent String
SELECT intent
  FROM big_cabinet_anchor_intents
 WHERE host = :host
   AND allowance = :allowance
   AND request_id = :request_id;
