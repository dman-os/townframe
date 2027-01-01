-- name: drawers_with_roster_doc :many
-- param: source String
-- returns: drawer Vec<u8>
SELECT drawer
  FROM big_cabinet_drawer_roster_docs
 WHERE source = :source
   AND active = 1
 ORDER BY drawer;
