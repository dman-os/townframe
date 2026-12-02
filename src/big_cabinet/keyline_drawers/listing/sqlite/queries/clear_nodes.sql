-- name: clear_nodes :exec
-- param: drawer Vec<u8>
DELETE FROM big_cabinet_listing_nodes
 WHERE drawer = :drawer;
