-- name: entries :many
-- param: drawer Vec<u8>
-- returns: doc Vec<u8>, kind String, state String, signer Vec<u8>, lapsed_at Option<i64>
SELECT doc
     , kind
     , state
     , signer
     , lapsed_at
  FROM big_cabinet_listing_entries
 WHERE drawer = :drawer
 ORDER BY doc;
