-- name: begin_local_founding :exec
-- param: drawer Vec<u8>
INSERT INTO big_cabinet_local_foundings (drawer, state)
VALUES (:drawer, 'pending');
