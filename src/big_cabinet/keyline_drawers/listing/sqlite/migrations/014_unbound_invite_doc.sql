-- Read submission and collection contacts from the retained invite replica (ADR 085 §1).
-- Pre-release attempts have no invite document id and cannot be resumed.
DROP TABLE big_cabinet_unbound_realms;
CREATE TABLE big_cabinet_unbound_realms (
    group_id BLOB PRIMARY KEY
  , steward BLOB NOT NULL UNIQUE
  , device BLOB NOT NULL UNIQUE
  , invite_drawer BLOB NOT NULL
  , invite_realm BLOB NOT NULL
  , bid_doc BLOB NOT NULL
  , invite_doc BLOB NOT NULL
  , bid_device BLOB NOT NULL
  , expires_at_ms INTEGER
  , nonce BLOB NOT NULL
  , invite_commitment BLOB NOT NULL
) STRICT;

-- Enrollment needs the local founder keys after restart, not a user-visible realm.
-- Forgetting either invite individual invalidates the locator.
CREATE TABLE big_cabinet_invite_founders (
    drawer BLOB PRIMARY KEY
  , group_id BLOB NOT NULL
  , steward BLOB NOT NULL UNIQUE REFERENCES big_cabinet_invite_individuals(individual) ON DELETE CASCADE
  , device BLOB NOT NULL UNIQUE REFERENCES big_cabinet_invite_individuals(individual) ON DELETE CASCADE
) STRICT;
