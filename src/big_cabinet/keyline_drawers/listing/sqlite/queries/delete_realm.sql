-- name: delete_realm :exec
-- param: drawer Vec<u8>
DELETE FROM big_cabinet_realms
 WHERE drawer = :drawer;
