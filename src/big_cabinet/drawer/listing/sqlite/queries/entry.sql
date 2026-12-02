-- name: entry :optional
-- param: drawer Vec<u8>
-- param: doc Vec<u8>
-- returns: kind String, state String, signer Vec<u8>, lapsed_at Option<i64>
SELECT kind
     , state
     , signer
     , lapsed_at
  FROM big_cabinet_listing_entries
 WHERE drawer = :drawer
   AND doc = :doc;
