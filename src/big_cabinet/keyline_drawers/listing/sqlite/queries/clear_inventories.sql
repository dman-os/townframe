-- name: clear_inventories :exec
-- param: drawer Vec<u8>
DELETE FROM big_cabinet_listing_inventories
 WHERE drawer = :drawer;
