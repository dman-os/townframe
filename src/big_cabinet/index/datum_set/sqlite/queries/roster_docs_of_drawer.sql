-- name: roster_docs_of_drawer :many
-- param: drawer Vec<u8>
-- returns: source String
SELECT source
  FROM big_cabinet_drawer_roster_docs
 WHERE drawer = :drawer
   AND active = 1
 ORDER BY source;
