-- name: declared_trees_through :exec
-- param: through i64
-- param: principal Vec<u8>
UPDATE hive_declared
   SET trees_through = max(trees_through, :through)
 WHERE principal = :principal
