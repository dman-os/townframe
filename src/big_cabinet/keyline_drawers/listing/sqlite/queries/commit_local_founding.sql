-- name: commit_local_founding :exec
-- param: drawer Vec<u8>
UPDATE big_cabinet_local_foundings
   SET state = 'committed'
 WHERE drawer = :drawer
   AND state = 'pending';
