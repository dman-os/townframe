-- name: fragment_epochs :many
-- param: tree_id Vec<u8>
-- returns: fragment_head Vec<u8>, pcs_update_hash Option<Vec<u8>>, signed Vec<u8>
SELECT fragment_head
     , pcs_update_hash
     , signed
  FROM sedimentree_fragments
 WHERE tree_id = :tree_id
