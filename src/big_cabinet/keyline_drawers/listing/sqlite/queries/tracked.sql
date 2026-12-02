-- name: tracked :many
-- returns: drawer Vec<u8>, descriptor Vec<u8>
SELECT drawer
     , descriptor
  FROM big_cabinet_listing_drawers
 ORDER BY drawer;
