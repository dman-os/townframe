-- A source is a document, not a drawer. Only a verified directory can designate it
-- as an active roster. Stated access neither grants nor proves Keyline authority.
CREATE TABLE big_cabinet_roster_entries (
    source TEXT NOT NULL
    , datum_tag TEXT NOT NULL
    , target TEXT NOT NULL
    , access TEXT NOT NULL
    , PRIMARY KEY (source, datum_tag, target)
) STRICT;

CREATE INDEX big_cabinet_roster_entries_target_idx
    ON big_cabinet_roster_entries (target, datum_tag, source);
