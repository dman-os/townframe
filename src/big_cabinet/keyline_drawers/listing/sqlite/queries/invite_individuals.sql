-- name: invite_individuals :many
-- returns: individual Vec<u8>, frozen bool, served bool
SELECT individual
     , frozen
     , served
  FROM big_cabinet_invite_individuals
 ORDER BY individual;
