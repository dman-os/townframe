-- Verified mapping from a drawer's node key (32 bytes) to the active roster
-- source documents it selects. Owned by the drawer follower; `datum_set` keeps
-- this table hive-only with no Keyline dependency so reads and Step 3 predicates
-- join it directly against `big_cabinet_roster_entries`.
CREATE TABLE big_cabinet_drawer_roster_docs (
    drawer BLOB NOT NULL
    , source TEXT NOT NULL
    , PRIMARY KEY (drawer, source)
) STRICT;

CREATE INDEX big_cabinet_drawer_roster_docs_by_source
    ON big_cabinet_drawer_roster_docs (source, drawer);
