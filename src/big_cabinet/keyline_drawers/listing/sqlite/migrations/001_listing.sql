-- The drawers the listing worker follows, and the nodes of each whose certificates move its rows.
CREATE TABLE big_cabinet_listing_drawers (
    drawer BLOB PRIMARY KEY
  , descriptor BLOB NOT NULL
) STRICT;

CREATE TABLE big_cabinet_listing_nodes (
    node BLOB PRIMARY KEY
  , drawer BLOB NOT NULL
  , role TEXT NOT NULL
) STRICT;

CREATE INDEX big_cabinet_listing_nodes_by_drawer
    ON big_cabinet_listing_nodes (drawer);

-- One row per doc a curator ever listed, in the state the worker last judged it: `listed`,
-- `delisted` (a current curator hides it) or `lapsed` (its signer stopped standing in Curators;
-- kept until dismissed). `signer` is the last good signer, `lapsed_at` the certificate position the
-- worker judged it at. A stranger's doc has no row.
CREATE TABLE big_cabinet_listing_entries (
    drawer BLOB NOT NULL
  , doc BLOB NOT NULL
  , kind TEXT NOT NULL
  , state TEXT NOT NULL
  , signer BLOB NOT NULL
  , lapsed_at INTEGER
  , PRIMARY KEY (drawer, doc)
) STRICT;

CREATE INDEX big_cabinet_listing_entries_by_doc
    ON big_cabinet_listing_entries (doc);

-- Where the certificate walk stands. The row is written in the transaction that writes the
-- entries the walk produced.
CREATE TABLE big_cabinet_listing_cursor (
    id INTEGER PRIMARY KEY CHECK (id = 0)
  , position INTEGER NOT NULL
) STRICT;
