-- name: tree_items :many
-- param: with_origin i64
-- param: tree_id Vec<u8>
-- returns: kind i64, head Vec<u8>, digest Vec<u8>, signed Vec<u8>, header Vec<u8>, blob_len i64, covers i64
-- Only an author audit needs the KHE v1 prefix (tag, version, ref and three digests).
-- A fragment's envelope says nothing about its members' encryption epochs.
SELECT 0 AS kind
     , commit_id AS head
     , digest
     , signed
     , CASE WHEN :with_origin THEN coalesce(substr(blob, 1, 132), x'') ELSE x'' END AS header
     , CASE WHEN :with_origin THEN length(blob) ELSE 0 END AS blob_len
     , 1 AS covers
  FROM sedimentree_commits
 WHERE tree_id = :tree_id
 UNION ALL
SELECT 1 AS kind
     , fragment_head AS head
     , digest
     , signed
     , x'' AS header
     , 0 AS blob_len
     , covers
  FROM sedimentree_fragments
 WHERE tree_id = :tree_id
