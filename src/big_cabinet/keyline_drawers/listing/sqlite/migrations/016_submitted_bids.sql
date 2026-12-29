-- What this node has asked to join. The keys of an attempt sit in big_cabinet_unbound_realms only
-- until it binds or fails, so its outcome is kept here. The row holds nothing that opens the invite
-- or the drawer: no link, nonce, commitment or key.
CREATE TABLE big_cabinet_submitted_bids (
    group_id BLOB PRIMARY KEY
  , invite_drawer BLOB NOT NULL
  , submitted_at_ms INTEGER NOT NULL
  , expires_at_ms INTEGER
    -- What the invite said of the drawer when the bid was made, as JSON.
  , notice TEXT NOT NULL
    -- NULL until the attempt ends here. The drawer is known once an admission has been verified.
  , outcome TEXT CHECK (outcome IN ('joined', 'alreadyHeld', 'invalid'))
  , drawer BLOB
) STRICT;
