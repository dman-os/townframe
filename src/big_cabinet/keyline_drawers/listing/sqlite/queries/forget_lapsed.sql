-- name: forget_lapsed :exec
-- param: individual Vec<u8>
-- param: drawer Vec<u8>
DELETE FROM big_cabinet_drawer_known
 WHERE individual = :individual
   AND drawer = :drawer
   AND standing = 'lapsed';
