-- name: own_profile :optional
-- returns: person Vec<u8>, drawer Vec<u8>, descriptor Vec<u8>, doc Vec<u8>
SELECT person
     , drawer
     , descriptor
     , doc
  FROM big_cabinet_own_profile
 WHERE only = 1;
