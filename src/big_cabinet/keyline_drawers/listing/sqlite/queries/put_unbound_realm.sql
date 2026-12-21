-- name: put_unbound_realm :exec
-- param: group_id Vec<u8>
-- param: steward Vec<u8>
-- param: device Vec<u8>
-- param: invite_drawer Vec<u8>
-- param: invite_realm Vec<u8>
-- param: bid_doc Vec<u8>
-- param: bid_addresses String
-- param: collect_card String
-- param: bid_device Option<Vec<u8>>
-- param: bid_node_card String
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
  , bid_addresses
  , collect_card
  , bid_device
  , bid_node_card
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
  , :bid_addresses
  , :collect_card
  , :bid_device
  , :bid_node_card
  , :expires_at_ms
  , :nonce
  , :invite_commitment
);
