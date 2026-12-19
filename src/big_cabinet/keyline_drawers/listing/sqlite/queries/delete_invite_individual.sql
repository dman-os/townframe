-- name: delete_invite_individual :exec
-- param: individual Vec<u8>
DELETE FROM big_cabinet_invite_individuals
 WHERE individual = :individual;
