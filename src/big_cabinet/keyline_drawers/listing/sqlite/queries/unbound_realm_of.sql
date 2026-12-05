-- name: unbound_realm_of :optional
-- param: individual Vec<u8>
-- returns: group_id Vec<u8>, role String
SELECT group_id
     , CASE WHEN steward = :individual THEN 'steward' ELSE 'device' END AS role
  FROM big_cabinet_unbound_realms
 WHERE steward = :individual
    OR device = :individual;
