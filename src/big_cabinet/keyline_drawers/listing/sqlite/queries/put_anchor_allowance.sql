-- name: put_anchor_allowance :exec
-- param: id Vec<u8>
-- param: principal Vec<u8>
-- param: policy String
INSERT INTO big_cabinet_anchor_allowances (id, principal, policy)
VALUES (:id, :principal, :policy)
    ON CONFLICT (id) DO UPDATE SET policy = excluded.policy
 WHERE principal = excluded.principal;
