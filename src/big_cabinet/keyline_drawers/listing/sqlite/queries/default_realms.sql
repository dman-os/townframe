-- name: default_realms :many
-- returns: drawer Vec<u8>, group_id Vec<u8>, steward Vec<u8>, device Vec<u8>, descriptor Vec<u8>, realm_default bool, system bool, standing String, lapsed_at Option<i64>
SELECT drawer
     , group_id
     , steward
     , device
     , descriptor
     , realm_default
     , system
     , standing
     , lapsed_at
  FROM big_cabinet_realms
 WHERE realm_default
   AND standing = 'held'
 ORDER BY drawer;
