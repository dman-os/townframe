-- The principals the higher layer declared as partitions (docs/scratch/big-hive-group-parts-design.md):
-- a declared principal's part is the one keyed by its 32 bytes, and what peers may read of it is
-- `GroupPartPolicy`'s verdict. Declarations are hive-wide and durable: Keyline is one shared graph,
-- so there is no per-individual scope.
--
-- `state` is the part's upkeep: 0 `Backfilling` (just declared, the worker derives membership from
-- the positions below), 1 `Rescanning` (a large change, the same), 2 `Ready`, 3 `Retiring`
-- (undeclared, the worker removes the part's membership and then the row). Only a `Ready` part is
-- served: any other is `UnknownPart` to a peer, whose route keeps its cursor.
--
-- The worker walks two sources (ADR 071), each with one position per part, both from 0 for a new
-- declaration: `keyline_through` is the last Keyline certificate `seq` the part's jobs settled, and
-- `trees_through` the same over the local arrivals part (one marker per tree held), as a part-store
-- rev. `keyline_head` and `trees_head` are the heads of the two sources when the part was
-- declared: a `Backfilling` part is `Ready` once both positions have reached them.
CREATE TABLE hive_declared (
      principal BLOB PRIMARY KEY CHECK (length(principal) = 32)
    , state INTEGER NOT NULL CHECK (state IN (0, 1, 2, 3))
    , keyline_through INTEGER NOT NULL DEFAULT 0
    , trees_through INTEGER NOT NULL DEFAULT 0
    , keyline_head INTEGER NOT NULL DEFAULT 0
    , trees_head INTEGER NOT NULL DEFAULT 0
) STRICT, WITHOUT ROWID;
