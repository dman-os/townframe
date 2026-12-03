-- name: holds_head :one
-- param: tree_id Vec<u8>
-- param: head Vec<u8>
-- returns: held bool
SELECT EXISTS ( SELECT 1
                  FROM sedimentree_commits
                 WHERE tree_id = :tree_id
                   AND commit_id = :head
              )
    OR EXISTS ( SELECT 1
                  FROM sedimentree_fragments
                 WHERE tree_id = :tree_id
                   AND fragment_head = :head
                   AND covers = 1
              ) AS held
