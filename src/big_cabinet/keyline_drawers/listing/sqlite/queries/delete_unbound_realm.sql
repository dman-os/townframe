-- name: delete_unbound_realm :exec
-- param: group_id Vec<u8>
DELETE FROM big_cabinet_unbound_realms
 WHERE group_id = :group_id;
