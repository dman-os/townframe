-- name: known_drawers :many
-- param: individual Vec<u8>
-- returns: drawer Vec<u8>, descriptor Vec<u8>, realm_default bool, standing String, lapsed_at Option<i64>
SELECT drawer
     , descriptor
     , realm_default
     , standing
     , lapsed_at
  FROM big_cabinet_drawer_known
 WHERE individual = :individual
 ORDER BY drawer;
