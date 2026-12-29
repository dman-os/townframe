-- name: end_submitted_bid :exec
-- param: outcome String
-- param: drawer Option<Vec<u8>>
-- param: group_id Vec<u8>
UPDATE big_cabinet_submitted_bids
   SET outcome = :outcome
     , drawer = :drawer
 WHERE group_id = :group_id;
