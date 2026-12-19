-- name: declare_principal :exec
-- param: principal Vec<u8>
-- param: state i64
-- param: keyline_head i64
-- param: trees_head i64
-- A new declaration starts at position 0 on both sources, with the heads they have now. One that
-- is declared already is left alone, except a retiring one, which starts again.
INSERT INTO hive_declared (principal, state, keyline_head, trees_head)
VALUES (:principal, :state, :keyline_head, :trees_head)
    ON CONFLICT (principal) DO UPDATE
   SET state = :state
     , keyline_through = 0
     , trees_through = 0
     , keyline_head = :keyline_head
     , trees_head = :trees_head
 WHERE hive_declared.state = 3
