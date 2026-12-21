-- name: anchor_enrollment :optional
-- param: id Vec<u8>
-- returns: id Vec<u8>, request String, realm Vec<u8>, phase String, version i64, deadline i64
SELECT id
     , request
     , realm
     , phase
     , version
     , deadline
  FROM big_cabinet_anchor_enrollments
 WHERE id = :id;
