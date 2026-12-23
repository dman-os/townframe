-- name: anchor_allowance :optional
-- param: id Vec<u8>
-- returns: policy String
SELECT policy
  FROM big_cabinet_anchor_allowances
 WHERE id = :id;
