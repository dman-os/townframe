-- name: found_anchor_service :exec
-- param: service Vec<u8>
-- param: realm Vec<u8>
-- param: id Vec<u8>
-- param: version i64
UPDATE big_cabinet_anchor_realms
   SET service = :service
 WHERE realm = :realm
   AND service IS NULL
   AND EXISTS (
       SELECT 1
         FROM big_cabinet_anchor_enrollments
        WHERE id = :id
          AND realm = :realm
          AND version = :version
          AND phase = 'preparing'
   );
