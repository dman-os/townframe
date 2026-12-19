-- name: declared_one :optional
-- param: principal Vec<u8>
-- returns: state i64, keyline_through i64, trees_through i64, keyline_head i64, trees_head i64
SELECT state
     , keyline_through
     , trees_through
     , keyline_head
     , trees_head
  FROM hive_declared
 WHERE principal = :principal
