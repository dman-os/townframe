-- name: anchor_intents :many
-- returns: intent String
SELECT intent
  FROM big_cabinet_anchor_intents
 ORDER BY host, allowance, request_id;
