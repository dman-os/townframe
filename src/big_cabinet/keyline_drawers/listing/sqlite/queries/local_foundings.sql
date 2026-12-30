-- name: local_foundings :many
-- returns: drawer Vec<u8>, committed bool
SELECT drawer
     , state = 'committed' AS committed
  FROM big_cabinet_local_foundings
 ORDER BY drawer;
