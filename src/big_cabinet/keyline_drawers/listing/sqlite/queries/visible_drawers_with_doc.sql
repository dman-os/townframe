-- name: visible_drawers_with_doc :many
-- param: doc Vec<u8>
-- returns: drawer Vec<u8>
SELECT drawer
  FROM big_cabinet_listing_entries
 WHERE doc = :doc
   AND state <> 'delisted';
