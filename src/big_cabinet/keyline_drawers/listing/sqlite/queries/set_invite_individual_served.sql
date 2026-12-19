-- name: set_invite_individual_served :exec
-- param: served bool
-- param: individual Vec<u8>
UPDATE big_cabinet_invite_individuals
   SET served = :served
 WHERE individual = :individual;
