-- name: anchor_service_deadline :one
-- param: expires_at_ms i64
-- param: realm Vec<u8>
-- returns: deadline i64
SELECT MAX(:expires_at_ms, COALESCE(MAX(deadline), :expires_at_ms)) AS deadline
  FROM big_cabinet_anchor_enrollments
 WHERE realm = :realm
   AND phase = 'active';
