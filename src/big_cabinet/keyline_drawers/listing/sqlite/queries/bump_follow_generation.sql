-- name: bump_follow_generation :exec
UPDATE big_cabinet_listing_follow
   SET generation = generation + 1
 WHERE id = 0;
