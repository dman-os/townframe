-- name: anchor_capacity :one
-- param: allowance Vec<u8>
-- returns: slots i64, bytes i64, objects i64, concurrent i64
SELECT COUNT(*) AS slots
     , COALESCE(SUM(bytes), 0) AS bytes
     , COALESCE(SUM(objects), 0) AS objects
     , COALESCE(SUM(concurrent), 0) AS concurrent
  FROM big_cabinet_anchor_enrollments
 WHERE allowance = :allowance
   AND phase IN ('reserved', 'preparing', 'active');
