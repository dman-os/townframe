-- Private to this node. Neither a listing nor a Keyline grant implies a commitment.
CREATE TABLE big_cabinet_anchor_allowances (
    id BLOB PRIMARY KEY NOT NULL
  , principal BLOB NOT NULL
  , policy TEXT NOT NULL
) STRICT;

-- A realm slot is reserved before minting. It is deliberately not a human realm.
CREATE TABLE big_cabinet_anchor_realms (
    drawer BLOB PRIMARY KEY NOT NULL
  , descriptor BLOB NOT NULL
  , realm BLOB NOT NULL UNIQUE
  , proxy BLOB UNIQUE
  , device BLOB UNIQUE
  , steward BLOB UNIQUE
  , service BLOB UNIQUE
  , CHECK ((proxy IS NULL) = (device IS NULL) AND (device IS NULL) = (steward IS NULL))
) STRICT;

-- A live row reserves capacity. The same row in active state IS the charge and
-- recoverable obligation; there is no second counter to update on a retry.
CREATE TABLE big_cabinet_anchor_enrollments (
    id BLOB PRIMARY KEY NOT NULL
  , allowance BLOB NOT NULL REFERENCES big_cabinet_anchor_allowances(id)
  , request_id BLOB NOT NULL
  , request TEXT NOT NULL
  , realm BLOB NOT NULL REFERENCES big_cabinet_anchor_realms(realm)
  , phase TEXT NOT NULL CHECK (phase IN ('reserved', 'preparing', 'active', 'expired', 'withdrawn'))
  , version INTEGER NOT NULL
  , deadline INTEGER NOT NULL
  , bytes INTEGER NOT NULL CHECK (bytes > 0)
  , objects INTEGER NOT NULL CHECK (objects > 0)
  , concurrent INTEGER NOT NULL CHECK (concurrent > 0)
  , UNIQUE (allowance, request_id)
) STRICT;
CREATE INDEX big_cabinet_anchor_by_realm ON big_cabinet_anchor_enrollments(realm, phase);
CREATE INDEX big_cabinet_anchor_deadline ON big_cabinet_anchor_enrollments(phase, deadline);
CREATE INDEX big_cabinet_anchor_budget ON big_cabinet_anchor_enrollments(allowance, phase);

CREATE TABLE big_cabinet_anchor_intents (
    host BLOB NOT NULL
  , allowance BLOB NOT NULL
  , request_id BLOB NOT NULL
  , intent TEXT NOT NULL
  , PRIMARY KEY (host, allowance, request_id)
) STRICT;
