-- name: expire_anchors :exec
-- param: now_ms i64
UPDATE big_cabinet_anchor_enrollments
   SET phase = 'expired'
     , version = version + 1
 WHERE phase IN ('reserved', 'preparing', 'active')
   AND deadline <= :now_ms;
