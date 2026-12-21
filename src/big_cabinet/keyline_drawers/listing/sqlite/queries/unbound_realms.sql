-- name: unbound_realms :many
-- returns: group_id Vec<u8>, steward Vec<u8>, device Vec<u8>, invite_drawer Vec<u8>, invite_realm Vec<u8>, bid_doc Vec<u8>, bid_addresses String, collect_card String, bid_device Option<Vec<u8>>, bid_node_card String, expires_at_ms Option<i64>, nonce Vec<u8>, invite_commitment Vec<u8>
-- into: crate::keyline_drawers::listing::sqlite::UnboundRealmRow
SELECT group_id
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
  FROM big_cabinet_unbound_realms
 ORDER BY group_id;
