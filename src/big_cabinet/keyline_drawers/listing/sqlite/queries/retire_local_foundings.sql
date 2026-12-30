-- name: retire_local_foundings :exec
UPDATE big_cabinet_local_foundings
   SET state = 'retiring'
 WHERE state = 'pending';
