-- name: anchor_publication :optional
-- param: realm Vec<u8>
-- returns: device Vec<u8>, service Vec<u8>
SELECT device
     , service
  FROM big_cabinet_anchor_realms
 WHERE realm = :realm
   AND device IS NOT NULL
   AND service IS NOT NULL;
