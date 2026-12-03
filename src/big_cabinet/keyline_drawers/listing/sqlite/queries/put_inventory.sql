-- name: put_inventory :exec
-- param: doc Vec<u8>
-- param: drawer Vec<u8>
INSERT INTO big_cabinet_listing_inventories (doc, drawer)
VALUES (:doc, :drawer)
ON CONFLICT (doc) DO UPDATE SET drawer = excluded.drawer;
