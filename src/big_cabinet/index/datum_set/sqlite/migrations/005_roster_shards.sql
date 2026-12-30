-- Verified `drawer.rosterShard/<docId>` link edges from one source document to
-- a linked shard. A link is only projected facts, not proof of shard authority
-- or drawer selection.
CREATE TABLE big_cabinet_roster_shards (
    source TEXT NOT NULL
    , target TEXT NOT NULL
    , PRIMARY KEY (source, target)
) STRICT;

CREATE INDEX big_cabinet_roster_shards_target_idx
    ON big_cabinet_roster_shards (target, source);
