-- name: anchor_contacts :many
-- param: now i64
-- returns: intent String, binding String
SELECT intent
     , binding
  FROM big_cabinet_anchor_intents
 WHERE until_ms > :now;
