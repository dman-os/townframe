-- name: invite_founder :optional
-- param: drawer Vec<u8>
-- returns: drawer Vec<u8>, group_id Vec<u8>, steward Vec<u8>, device Vec<u8>
SELECT drawer
     , group_id
     , steward
     , device
  FROM big_cabinet_invite_founders
 WHERE drawer = :drawer;
