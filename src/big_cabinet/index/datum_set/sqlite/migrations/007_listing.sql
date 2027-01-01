-- What a drawer lists is read from its rosters now, so a document that leaves one has to be known to
-- have been there: whoever holds it from this drawer is told that it left. A roster document the
-- drawer dropped and an entry its source took back therefore stay as rows that state nothing.
ALTER TABLE big_cabinet_drawer_roster_docs
    ADD COLUMN active INTEGER NOT NULL DEFAULT 1;

-- Where the reader of the hive's access feed stands. A change of who may read a listed document is
-- recorded in the frontier like a change of the listing, because it changes what a reader of the
-- drawer sees.
CREATE TABLE big_cabinet_datum_set_access (
    id INTEGER PRIMARY KEY NOT NULL CHECK (id = 0)
    , position INTEGER NOT NULL
) STRICT;

-- Where an entry stands in the order the listing changed in: the cursor of whoever watches a drawer.
-- A change gives every row of the item the same new position, past all the others, so a page that
-- ends between two positions never splits an item.
ALTER TABLE big_cabinet_roster_entries
    ADD COLUMN position INTEGER NOT NULL DEFAULT 0;

CREATE INDEX big_cabinet_roster_entries_position_idx
    ON big_cabinet_roster_entries (position);

CREATE INDEX big_cabinet_roster_entries_source_position_idx
    ON big_cabinet_roster_entries (source, position);
