-- name: fragment_verdicts :many
-- returns: fragment_head Vec<u8>, covers i64, digest Vec<u8>
SELECT fragment_head
     , covers
     , digest
  FROM sedimentree_fragments
 ORDER BY fragment_head
