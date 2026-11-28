-- The keys an individual learned of content by following the keys a later write's envelope lists,
-- as keyhive's causal decrypt does, and used to open that content again on its own. Kept apart
-- from `kh_content_key`, which also holds the key of content the individual wrote before its
-- rotation was applied: that content must stay unopenable until the rotation is applied (the
-- durability law of the keyhive driver), so a key found there does not open anything. A key is
-- here only after it opened the content it is kept for.
CREATE TABLE kh_learned_key (
      individual_id BLOB NOT NULL CHECK (length(individual_id) = 32)
    , doc_id BLOB NOT NULL CHECK (length(doc_id) = 32)
    , content_ref BLOB NOT NULL
    , sealed BLOB NOT NULL
    , nonce BLOB NOT NULL CHECK (length(nonce) = 12)
    , dek_id TEXT NOT NULL
    , dek_version INTEGER NOT NULL
    , PRIMARY KEY (individual_id, doc_id, content_ref)
) STRICT, WITHOUT ROWID;
