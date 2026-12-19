-- Unbound target realm proxies (G''/S''/D'') minted for an invite bid before the target drawer id
-- is known (ADR 077 section 6). Seeds and key-encryption keys sit in the keyring under the group
-- id until commitment verification binds the proxy into `big_cabinet_realms` or discards it.
CREATE TABLE big_cabinet_unbound_realms (
    group_id BLOB PRIMARY KEY
  , steward BLOB NOT NULL UNIQUE
  , device BLOB NOT NULL UNIQUE
  , invite_drawer BLOB NOT NULL
  , invite_realm BLOB NOT NULL
  , bid_doc BLOB NOT NULL
  , nonce BLOB NOT NULL
  , invite_commitment BLOB NOT NULL
) STRICT;

-- Standalone and throwaway individuals held by the invite subsystem (throwaway invite owners,
-- per-invitee bid realm stewards/devices, shared invite ushers, and transient invite readers).
-- Kept out of `big_cabinet_realms` so user drawer listings never surface throwaway invite drawers.
CREATE TABLE big_cabinet_invite_individuals (
    individual BLOB PRIMARY KEY
  , frozen INTEGER NOT NULL
  , served INTEGER NOT NULL
) STRICT;
