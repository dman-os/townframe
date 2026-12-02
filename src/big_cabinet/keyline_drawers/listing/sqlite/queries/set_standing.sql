-- name: set_standing :exec
-- param: standing String
-- param: lapsed_at Option<i64>
-- param: individual Vec<u8>
-- param: drawer Vec<u8>
UPDATE big_cabinet_drawer_known
   SET standing = :standing
     , lapsed_at = :lapsed_at
 WHERE individual = :individual
   AND drawer = :drawer;
