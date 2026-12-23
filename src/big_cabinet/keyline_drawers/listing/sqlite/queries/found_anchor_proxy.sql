-- name: found_anchor_proxy :exec
-- param: proxy Vec<u8>
-- param: steward Vec<u8>
-- param: device Vec<u8>
-- param: realm Vec<u8>
UPDATE big_cabinet_anchor_realms
   SET proxy = :proxy
     , steward = :steward
     , device = :device
 WHERE realm = :realm
   AND proxy IS NULL;
