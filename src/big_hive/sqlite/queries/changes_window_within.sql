-- name: changes_window_within :many
-- param: after_rev i64
-- param: after_tree Vec<u8>
-- param: until i64
-- param: limit i64
-- returns: tree_id Vec<u8>, rev i64, live bool
SELECT tree_id
     , rev
     , live
  FROM sedimentree_trees
 WHERE (rev, tree_id) > (:after_rev, :after_tree)
   AND rev <= :until
 ORDER BY rev
        , tree_id
 LIMIT :limit
