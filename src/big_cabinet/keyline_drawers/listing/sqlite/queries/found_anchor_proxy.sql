-- name: found_anchor_proxy :exec
-- param: proxy Vec<u8>
-- param: steward Vec<u8>
-- param: device Vec<u8>
-- param: realm Vec<u8>
-- param: id Vec<u8>
-- param: version i64
UPDATE big_cabinet_anchor_realms
   SET proxy = :proxy
     , steward = :steward
     , device = :device
 WHERE realm = :realm
   AND proxy IS NULL
   AND EXISTS (
       SELECT 1
         FROM big_cabinet_anchor_enrollments
        WHERE id = :id
          AND realm = :realm
          AND version = :version
          AND phase = 'reserved'
   );
