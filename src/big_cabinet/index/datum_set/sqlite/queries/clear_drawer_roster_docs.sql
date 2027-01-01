-- name: clear_drawer_roster_docs :exec
-- param: drawer Vec<u8>
UPDATE big_cabinet_drawer_roster_docs
   SET active = 0
 WHERE drawer = :drawer;
