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
