-- name: inventory_drawer :optional
-- param: doc Vec<u8>
-- returns: drawer Vec<u8>
SELECT drawer
  FROM big_cabinet_listing_inventories
 WHERE doc = :doc;
