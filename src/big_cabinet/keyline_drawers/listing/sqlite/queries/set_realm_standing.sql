-- name: set_realm_standing :exec
-- param: standing String
-- param: lapsed_at Option<i64>
-- param: drawer Vec<u8>
UPDATE big_cabinet_realms
   SET standing = :standing
     , lapsed_at = :lapsed_at
 WHERE drawer = :drawer;
