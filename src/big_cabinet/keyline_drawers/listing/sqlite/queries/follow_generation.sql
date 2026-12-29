-- name: follow_generation :one
-- returns: generation i64
SELECT generation
  FROM big_cabinet_listing_follow
 WHERE id = 0;
