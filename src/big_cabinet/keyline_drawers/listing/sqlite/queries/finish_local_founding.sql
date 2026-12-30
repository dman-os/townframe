-- name: finish_local_founding :exec
-- param: drawer Vec<u8>
DELETE FROM big_cabinet_local_foundings
 WHERE drawer = :drawer;
