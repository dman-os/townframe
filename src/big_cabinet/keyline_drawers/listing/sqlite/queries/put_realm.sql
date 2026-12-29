-- name: put_realm :exec
-- param: drawer Vec<u8>
-- param: group_id Vec<u8>
-- param: steward Vec<u8>
-- param: device Vec<u8>
-- param: descriptor Vec<u8>
-- param: realm_default bool
-- param: system bool
INSERT INTO big_cabinet_realms (drawer, group_id, steward, device, descriptor, realm_default, system, standing, lapsed_at)
VALUES (:drawer, :group_id, :steward, :device, :descriptor, :realm_default, :system, 'held', NULL);
