-- name: live_tree_count :one
-- returns: trees i64
SELECT COUNT(*) AS trees
  FROM sedimentree_trees
 WHERE live = 1
