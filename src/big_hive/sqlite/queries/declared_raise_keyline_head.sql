-- name: declared_raise_keyline_head :exec
-- param: head i64
-- param: principal Vec<u8>
-- A large change puts a ready part back to rescanning until its Keyline position reaches `head`.
UPDATE hive_declared
   SET state = 1
     , keyline_head = max(keyline_head, :head)
 WHERE principal = :principal
   AND state IN (1, 2)
