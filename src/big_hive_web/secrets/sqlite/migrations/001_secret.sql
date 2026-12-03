-- The node's secret material in its own OPFS database: the Ed25519 seed of its one individual and
-- the key-encryption key of the keyhive store's secret columns, 32 bytes each, by name. A
-- placeholder until a WebCrypto-held key exists (see `embedder`).
CREATE TABLE secret (
    name TEXT PRIMARY KEY
  , bytes BLOB NOT NULL
);
