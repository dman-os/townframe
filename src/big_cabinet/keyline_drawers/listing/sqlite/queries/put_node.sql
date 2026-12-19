-- name: put_node :exec
-- param: node Vec<u8>
-- param: drawer Vec<u8>
-- param: role String
INSERT INTO big_cabinet_listing_nodes (node, drawer, role)
VALUES (:node, :drawer, :role)
ON CONFLICT (node) DO UPDATE SET drawer = excluded.drawer, role = excluded.role;
