-- name: declared_keyline_through :exec
-- param: through i64
-- param: principal Vec<u8>
UPDATE hive_declared
   SET keyline_through = max(keyline_through, :through)
 WHERE principal = :principal
