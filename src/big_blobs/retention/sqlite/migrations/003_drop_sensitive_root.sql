-- A target and its claims were keyed by a root (`public` or `sensitive`) so a sensitive inventory
-- could claim the plaintext digests of a representation. No such inventory exists on the Keyline
-- layer: the root went dormant when the drawers moved off the roster, and the sensitive kind returns
-- with ADR 073's Sensitive node. A representation's ciphertext row is the one with a plaintext
-- link and is the only row an inventory claims; the plaintext digest stays a retained row without
-- one, as a pin does, so the root column carries nothing and goes.
ALTER TABLE big_blobs_retention DROP COLUMN root;

DELETE FROM big_blobs_writer_claims WHERE root = 'sensitive';
DELETE FROM big_blobs_writer_targets WHERE root = 'sensitive';

CREATE TABLE big_blobs_writer_targets_keyless (
    doc_id TEXT NOT NULL
  , drawer_id TEXT NOT NULL
  , name TEXT NOT NULL
  , inventory_id TEXT NOT NULL
  , PRIMARY KEY (doc_id, drawer_id, name)
) STRICT;
INSERT INTO big_blobs_writer_targets_keyless (doc_id, drawer_id, name, inventory_id)
SELECT doc_id, drawer_id, name, inventory_id FROM big_blobs_writer_targets;
DROP TABLE big_blobs_writer_targets;
ALTER TABLE big_blobs_writer_targets_keyless RENAME TO big_blobs_writer_targets;
CREATE INDEX big_blobs_writer_targets_inventory ON big_blobs_writer_targets (inventory_id);

CREATE TABLE big_blobs_writer_claims_keyless (
    doc_id TEXT NOT NULL
  , drawer_id TEXT NOT NULL
  , name TEXT NOT NULL
  , inventory_id TEXT NOT NULL
  , digest TEXT NOT NULL
  , length_octets INTEGER NOT NULL
  , PRIMARY KEY (doc_id, drawer_id, name, inventory_id, digest)
) STRICT;
INSERT INTO big_blobs_writer_claims_keyless (doc_id, drawer_id, name, inventory_id, digest, length_octets)
SELECT doc_id, drawer_id, name, inventory_id, digest, length_octets FROM big_blobs_writer_claims;
DROP TABLE big_blobs_writer_claims;
ALTER TABLE big_blobs_writer_claims_keyless RENAME TO big_blobs_writer_claims;
CREATE INDEX big_blobs_writer_claims_pair ON big_blobs_writer_claims (inventory_id, digest);
CREATE INDEX big_blobs_writer_claims_digest ON big_blobs_writer_claims (digest);
