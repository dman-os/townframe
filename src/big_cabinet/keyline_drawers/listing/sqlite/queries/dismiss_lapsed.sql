-- name: dismiss_lapsed :exec
-- param: drawer Vec<u8>
-- param: doc Vec<u8>
DELETE FROM big_cabinet_listing_entries
 WHERE drawer = :drawer
   AND doc = :doc
   AND state = 'lapsed';
