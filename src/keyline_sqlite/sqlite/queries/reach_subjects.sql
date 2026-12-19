-- name: reach_subjects :many
-- param: n Vec<u8>
-- returns: s Vec<u8>
-- The subjects `n` has positive standing over, through any chain of delegations: the reverse of
-- `reach_members`, answered from the target index in one range scan.
SELECT DISTINCT s
  FROM keyline_reach
 WHERE n = :n
