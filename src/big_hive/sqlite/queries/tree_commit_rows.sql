-- name: tree_commit_rows :many
-- param: tree_id Vec<u8>
-- returns: commit_id Vec<u8>, digest Vec<u8>, signed Vec<u8>, blob Vec<u8>
SELECT commit_id
     , digest
     , signed
     , blob
  FROM sedimentree_commits
 WHERE tree_id = :tree_id
