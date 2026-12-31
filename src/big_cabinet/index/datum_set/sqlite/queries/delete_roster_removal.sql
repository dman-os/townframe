-- name: delete_roster_removal :exec
-- param: source String
-- param: slot String
DELETE FROM big_cabinet_roster_removals
 WHERE source = :source
   AND slot = :slot;
