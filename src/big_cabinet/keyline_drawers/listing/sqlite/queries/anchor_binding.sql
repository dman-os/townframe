-- name: anchor_binding :optional
-- param: host Vec<u8>
-- param: allowance Vec<u8>
-- param: request_id Vec<u8>
-- returns: binding String
SELECT binding
  FROM big_cabinet_anchor_intents
 WHERE host = :host
   AND allowance = :allowance
   AND request_id = :request_id
   AND binding IS NOT NULL;
