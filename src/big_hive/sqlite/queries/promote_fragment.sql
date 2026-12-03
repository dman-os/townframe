-- name: promote_fragment :exec
-- param: tree_id Vec<u8>
-- param: fragment_head Vec<u8>
-- param: digest Vec<u8>
UPDATE sedimentree_fragments
   SET covers = 1
 WHERE tree_id = :tree_id
   AND fragment_head = :fragment_head
   AND digest = :digest
