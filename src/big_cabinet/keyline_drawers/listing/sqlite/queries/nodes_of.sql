-- name: nodes_of :many
-- param: drawer Vec<u8>
-- returns: node Vec<u8>, role String
SELECT node
     , role
  FROM big_cabinet_listing_nodes
 WHERE drawer = :drawer
 ORDER BY role;
