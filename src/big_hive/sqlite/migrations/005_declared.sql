-- The principals the higher layer declared as partitions (docs/scratch/big-hive-group-parts-design.md):
-- a declared principal's part is the one keyed by its 32 bytes, and what peers may read of it is
-- `GroupPartPolicy`'s verdict. Declarations are hive-wide and durable: Keyline is one shared graph,
-- so there is no per-individual scope.
--
-- `state` is the part's upkeep: 0 `Backfilling` (just declared, the worker derives membership from
-- `cursor`), 1 `Rescanning` (a large change, the same from `cursor`), 2 `Ready`. Only a `Ready` part
-- is served: any other is `UnknownPart` to a peer, whose route keeps its cursor. `cursor` is the
-- last document the worker settled, `NULL` before the first.
CREATE TABLE hive_declared (
      principal BLOB PRIMARY KEY CHECK (length(principal) = 32)
    , state INTEGER NOT NULL CHECK (state IN (0, 1, 2))
    , cursor BLOB CHECK (cursor IS NULL OR length(cursor) = 32)
) STRICT, WITHOUT ROWID;
