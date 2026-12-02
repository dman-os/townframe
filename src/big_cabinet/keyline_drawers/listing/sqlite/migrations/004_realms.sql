-- The realms of this node (ADR 073 section 7): for each drawer this node holds a direct grant on
-- (founded or admitted), the public ids of its realm proxy. `group_id` is the realm proxy group
-- (the principal every grant names), `steward` the key kept in the keyring that signs admin acts,
-- `device` the key that signs plain writes. The seeds are in the keyring, named by the drawer.
CREATE TABLE big_cabinet_realms (
    drawer BLOB PRIMARY KEY
  , group_id BLOB NOT NULL
  , steward BLOB NOT NULL UNIQUE
  , device BLOB NOT NULL UNIQUE
) STRICT;
