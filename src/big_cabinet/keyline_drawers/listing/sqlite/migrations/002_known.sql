-- The drawers an individual of this node knows, and whether it still stands in them. A drawer an
-- individual lost standing in stays as `lapsed` until the individual dismisses it. The listing is the
-- truth about standing: a row is rewritten from it whenever the drawers are listed.
CREATE TABLE big_cabinet_drawer_known (
    individual BLOB NOT NULL
  , drawer BLOB NOT NULL
  , descriptor BLOB NOT NULL
  , realm_default INTEGER NOT NULL
  , standing TEXT NOT NULL
  , lapsed_at INTEGER
  , PRIMARY KEY (individual, drawer)
) STRICT;

-- A cache of the realm default drawer an individual resolved to. It saves the scan of the known
-- drawers; the listing is the truth and a stale row is replaced by the next resolution.
CREATE TABLE big_cabinet_default_drawers (
    individual BLOB PRIMARY KEY
  , drawer BLOB NOT NULL
  , descriptor BLOB NOT NULL
) STRICT;
