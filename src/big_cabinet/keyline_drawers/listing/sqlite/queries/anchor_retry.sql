-- name: anchor_retry :optional
-- param: allowance Vec<u8>
-- param: request_id Vec<u8>
-- returns: id Vec<u8>
SELECT id
  FROM big_cabinet_anchor_enrollments
 WHERE allowance = :allowance
   AND request_id = :request_id;
