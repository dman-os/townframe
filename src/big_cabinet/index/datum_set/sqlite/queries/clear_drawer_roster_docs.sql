-- name: clear_drawer_roster_docs :exec
-- param: drawer Vec<u8>
DELETE FROM big_cabinet_drawer_roster_docs
 WHERE drawer = :drawer;
