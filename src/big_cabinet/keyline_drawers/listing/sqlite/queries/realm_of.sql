-- name: realm_of :optional
-- param: individual Vec<u8>
-- returns: drawer Vec<u8>, role String
SELECT drawer
     , CASE WHEN steward = :individual THEN 'steward' ELSE 'device' END AS role
  FROM big_cabinet_realms
 WHERE steward = :individual
    OR device = :individual;
