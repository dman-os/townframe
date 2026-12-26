-- name: anchor_realm :optional
-- param: drawer Vec<u8>
-- returns: realm Vec<u8>, descriptor Vec<u8>, proxy Option<Vec<u8>>, steward Option<Vec<u8>>, device Option<Vec<u8>>, service Option<Vec<u8>>, proof Option<String>
SELECT realm
     , descriptor
     , proxy
     , steward
     , device
     , service
     , proof
  FROM big_cabinet_anchor_realms
 WHERE drawer = :drawer;
