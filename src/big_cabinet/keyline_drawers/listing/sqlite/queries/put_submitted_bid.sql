-- name: put_submitted_bid :exec
-- param: group_id Vec<u8>
-- param: invite_drawer Vec<u8>
-- param: submitted_at_ms i64
-- param: expires_at_ms Option<i64>
-- param: notice String
INSERT INTO big_cabinet_submitted_bids (
    group_id
  , invite_drawer
  , submitted_at_ms
  , expires_at_ms
  , notice
)
VALUES (
    :group_id
  , :invite_drawer
  , :submitted_at_ms
  , :expires_at_ms
  , :notice
);
