-- name: node_of :many
-- param: node Vec<u8>
-- returns: drawer Vec<u8>, role String
SELECT drawer
     , role
  FROM big_cabinet_listing_nodes
 WHERE node = :node;
