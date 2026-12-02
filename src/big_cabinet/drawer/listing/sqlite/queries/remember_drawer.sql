-- name: remember_drawer :exec
-- param: individual Vec<u8>
-- param: drawer Vec<u8>
-- param: descriptor Vec<u8>
-- param: realm_default bool
INSERT INTO big_cabinet_drawer_known (individual, drawer, descriptor, realm_default, standing, lapsed_at)
VALUES (:individual, :drawer, :descriptor, :realm_default, 'held', NULL)
ON CONFLICT (individual, drawer) DO UPDATE
   SET descriptor = excluded.descriptor
     , realm_default = excluded.realm_default;
