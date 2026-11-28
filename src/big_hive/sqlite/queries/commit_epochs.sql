-- name: commit_epochs :many
-- param: tree_id Vec<u8>
-- returns: commit_id Vec<u8>, pcs_update_hash Option<Vec<u8>>, signed Vec<u8>
SELECT commit_id
     , pcs_update_hash
     , signed
  FROM sedimentree_commits
 WHERE tree_id = :tree_id
