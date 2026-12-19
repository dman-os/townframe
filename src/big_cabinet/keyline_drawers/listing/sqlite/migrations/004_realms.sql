-- The realms of this node (ADR 073 section 7): for each drawer this node holds a direct grant on
-- (founded or admitted), the public ids of its realm proxy. `group_id` is the realm proxy group
-- (the principal every grant names), `steward` the key kept in the keyring that signs admin acts,
-- `device` the key that signs plain writes. The seeds are in the keyring, named by the drawer.
-- The row is also what this node knows of the drawer: its descriptor, whether it is the realm's
-- default drawer, and whether the group still stands in it. A drawer the group lost standing in
-- stays as `lapsed` until it is dismissed. The listing is the truth about standing: a row is
-- rewritten from it whenever the drawers are listed.
CREATE TABLE big_cabinet_realms (
    drawer BLOB PRIMARY KEY
  , group_id BLOB NOT NULL
  , steward BLOB NOT NULL UNIQUE
  , device BLOB NOT NULL UNIQUE
  , descriptor BLOB NOT NULL
  , realm_default INTEGER NOT NULL
  , standing TEXT NOT NULL
  , lapsed_at INTEGER
) STRICT;
