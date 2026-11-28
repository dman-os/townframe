-- name: inert_fragments :many
-- param: tree_id Vec<u8>
-- returns: head Vec<u8>, digest Vec<u8>, signed Vec<u8>
SELECT fragment_head AS head
     , digest
     , signed
  FROM sedimentree_fragments
 WHERE tree_id = :tree_id
   AND covers = 0
