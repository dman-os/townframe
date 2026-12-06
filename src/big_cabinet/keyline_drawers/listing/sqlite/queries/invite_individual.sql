-- name: invite_individual :optional
-- param: individual Vec<u8>
-- returns: individual Vec<u8>, frozen bool, served bool
SELECT individual
     , frozen
     , served
  FROM big_cabinet_invite_individuals
 WHERE individual = :individual;
