-- name: submitted_bids :many
-- returns: group_id Vec<u8>, invite_drawer Vec<u8>, submitted_at_ms i64, expires_at_ms Option<i64>, notice String, outcome Option<String>, drawer Option<Vec<u8>>
SELECT group_id
     , invite_drawer
     , submitted_at_ms
     , expires_at_ms
     , notice
     , outcome
     , drawer
  FROM big_cabinet_submitted_bids
 ORDER BY submitted_at_ms DESC
     , group_id;
