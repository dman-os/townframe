-- One editorial removal occurrence, stated by one source for one target. Each occurrence keeps
-- its own slot, so two curators removing one target concurrently are both kept, and a target
-- stays removed while any occurrence for it stands. Whether an occurrence is still unreversed
-- is the settled document state, not a flag here: an add that observed an occurrence deletes
-- its slot, and one that never saw it leaves the slot standing.
CREATE TABLE big_cabinet_roster_removals (
    source TEXT NOT NULL
    , target TEXT NOT NULL
    , slot TEXT NOT NULL
    , PRIMARY KEY (source, slot)
) STRICT;

CREATE INDEX big_cabinet_roster_removals_target_idx
    ON big_cabinet_roster_removals (target, source);
