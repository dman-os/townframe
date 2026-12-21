-- name: transition_anchor :exec
-- param: phase String
-- param: deadline i64
-- param: id Vec<u8>
-- param: version i64
UPDATE big_cabinet_anchor_enrollments
   SET phase = :phase
     , version = version + 1
     , deadline = :deadline
 WHERE id = :id
   AND version = :version;
