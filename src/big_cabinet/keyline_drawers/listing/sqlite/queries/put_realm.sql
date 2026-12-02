-- name: put_realm :exec
-- param: drawer Vec<u8>
-- param: group_id Vec<u8>
-- param: steward Vec<u8>
-- param: device Vec<u8>
INSERT INTO big_cabinet_realms (drawer, group_id, steward, device)
VALUES (:drawer, :group_id, :steward, :device);
