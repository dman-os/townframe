-- name: forget_submitted_bids :exec
-- param: drawer Vec<u8>
DELETE FROM big_cabinet_submitted_bids
 WHERE drawer = :drawer;
