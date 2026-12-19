-- name: tree_fragment_rows :many
-- param: tree_id Vec<u8>
-- returns: fragment_head Vec<u8>, digest Vec<u8>, signed Vec<u8>, blob Vec<u8>
SELECT fragment_head
     , digest
     , signed
     , blob
  FROM sedimentree_fragments
 WHERE tree_id = :tree_id
