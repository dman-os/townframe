-- A roster entry states inclusion and nothing else: what a listed doc may be read or written
-- as is Keyline standing, evaluated live. Rebuild the table without the stored level; the rows
-- carry over as the same statements, so a database that applied 004 keeps its roster.
CREATE TABLE big_cabinet_roster_entries_next (
    source TEXT NOT NULL
    , datum_tag TEXT NOT NULL
    , target TEXT NOT NULL
    , PRIMARY KEY (source, datum_tag, target)
) STRICT;

INSERT INTO big_cabinet_roster_entries_next (source, datum_tag, target)
SELECT source, datum_tag, target FROM big_cabinet_roster_entries;

DROP TABLE big_cabinet_roster_entries;

ALTER TABLE big_cabinet_roster_entries_next RENAME TO big_cabinet_roster_entries;

CREATE INDEX big_cabinet_roster_entries_target_idx
    ON big_cabinet_roster_entries (target, datum_tag, source);
