-- name: reserve_anchor :exec
-- param: id Vec<u8>
-- param: allowance Vec<u8>
-- param: request_id Vec<u8>
-- param: request String
-- param: realm Vec<u8>
-- param: deadline i64
-- param: bytes i64
-- param: objects i64
-- param: concurrent i64
INSERT INTO big_cabinet_anchor_enrollments (
    id
  , allowance
  , request_id
  , request
  , realm
  , deadline
  , bytes
  , objects
  , concurrent
  , phase
  , version
) VALUES (
    :id
  , :allowance
  , :request_id
  , :request
  , :realm
  , :deadline
  , :bytes
  , :objects
  , :concurrent
  , 'reserved'
  , 1
);
