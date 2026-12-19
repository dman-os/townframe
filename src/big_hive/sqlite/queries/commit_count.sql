-- name: commit_count :one
-- returns: commits i64
SELECT COUNT(*) AS commits
  FROM sedimentree_commits
