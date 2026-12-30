-- Before the first keyring write until the drawer is tracked or retired.
-- An application command separately records its retry identity and receipt.
CREATE TABLE big_cabinet_local_foundings (
    drawer BLOB PRIMARY KEY
  , state TEXT NOT NULL CHECK (state IN ('pending', 'committed', 'retiring'))
) STRICT;
