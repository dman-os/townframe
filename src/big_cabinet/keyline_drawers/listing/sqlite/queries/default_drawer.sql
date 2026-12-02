-- name: default_drawer :optional
-- param: individual Vec<u8>
-- returns: drawer Vec<u8>, descriptor Vec<u8>
SELECT drawer
     , descriptor
  FROM big_cabinet_default_drawers
 WHERE individual = :individual;
