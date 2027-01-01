-- name: put_node :exec
-- param: drawer Vec<u8>
-- param: role String
-- param: node Vec<u8>
INSERT INTO big_cabinet_listing_nodes (drawer, role, node)
VALUES (:drawer, :role, :node);
