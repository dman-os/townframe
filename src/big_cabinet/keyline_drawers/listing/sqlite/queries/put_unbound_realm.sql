-- name: put_unbound_realm :exec
-- param: group_id Vec<u8>
-- param: steward Vec<u8>
-- param: device Vec<u8>
-- param: invite_drawer Vec<u8>
-- param: invite_realm Vec<u8>
-- param: bid_doc Vec<u8>
-- param: invite_doc Vec<u8>
-- param: bid_device Vec<u8>
-- param: expires_at_ms Option<i64>
-- param: nonce Vec<u8>
-- param: invite_commitment Vec<u8>
INSERT INTO big_cabinet_unbound_realms (
    group_id
  , steward
  , device
  , invite_drawer
  , invite_realm
  , bid_doc
  , invite_doc
  , bid_device
  , expires_at_ms
  , nonce
  , invite_commitment
)
VALUES (
    :group_id
  , :steward
  , :device
  , :invite_drawer
  , :invite_realm
  , :bid_doc
  , :invite_doc
  , :bid_device
  , :expires_at_ms
  , :nonce
  , :invite_commitment
);
