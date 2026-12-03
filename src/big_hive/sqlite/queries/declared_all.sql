-- name: declared_all :many
-- returns: principal Vec<u8>, state i64, keyline_through i64, trees_through i64, keyline_head i64, trees_head i64
SELECT principal
     , state
     , keyline_through
     , trees_through
     , keyline_head
     , trees_head
  FROM hive_declared
 ORDER BY principal
