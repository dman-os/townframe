-- name: found_anchor_service :exec
-- param: service Vec<u8>
-- param: realm Vec<u8>
UPDATE big_cabinet_anchor_realms
   SET service = :service
 WHERE realm = :realm
   AND proxy IS NOT NULL
   AND service IS NULL;
