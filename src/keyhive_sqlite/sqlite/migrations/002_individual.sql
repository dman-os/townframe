-- Secrets become multi-tenant: one database holds the secrets of several individuals (keyhive
-- individuals this host acts as), over one shared copy of everything public. The shared tables
-- (`kh_prekey_op`, `kh_cgka_op`, `kh_cgka_op_pred`, `kh_doc_epoch`, `kh_op_count`,
-- `kh_content_heads`) hold signed or public values every individual reads the same, and do not
-- change. The four tables below hold what one individual must not read of another's, so each is
-- rebuilt with `individual_id` leading its primary key: a read names its individual and is served
-- by the key, and nothing scans another individual's rows. They are rebuilt empty; nothing of the
-- old single-individual layout is carried over.
--
-- Each individual has its own data-encryption keys, wrapped under a key-encryption key of its
-- own that the embedder keeps outside the database, so one individual's rows cannot be opened with
-- another's key even by a read that names the wrong individual.

DROP TABLE kh_pending_event;
DROP TABLE kh_content_key;
DROP TABLE kh_key_pair;
DROP TABLE kh_dek;

-- The individuals this database holds secrets for. Only the id: the signing seed and the
-- key-encryption key are the embedder's, kept outside the database.
CREATE TABLE kh_individual (
      individual_id BLOB PRIMARY KEY CHECK (length(individual_id) = 32)
) STRICT, WITHOUT ROWID;

-- The wrapped data-encryption keys of an individual's secret columns: one row per
-- (individual, kind, version), so rows written under an old version stay readable while any exist.
CREATE TABLE kh_dek (
      individual_id BLOB NOT NULL CHECK (length(individual_id) = 32)
    , dek_id TEXT NOT NULL
    , dek_version INTEGER NOT NULL CHECK (dek_version >= 1)
    , algorithm TEXT NOT NULL
    , nonce BLOB NOT NULL CHECK (length(nonce) = 12)
    , wrapped_dek BLOB NOT NULL
    , kek_version INTEGER NOT NULL
    , PRIMARY KEY (individual_id, dek_id, dek_version)
) STRICT, WITHOUT ROWID;

-- Every key pair an individual holds, by public key. `sealed` is the secret key under the row's DEK
-- (AEAD, with the individual and the public key as associated data).
CREATE TABLE kh_key_pair (
      individual_id BLOB NOT NULL CHECK (length(individual_id) = 32)
    , public_key BLOB NOT NULL CHECK (length(public_key) = 32)
    , sealed BLOB NOT NULL
    , nonce BLOB NOT NULL CHECK (length(nonce) = 12)
    , dek_id TEXT NOT NULL
    , dek_version INTEGER NOT NULL
    , PRIMARY KEY (individual_id, public_key)
) STRICT, WITHOUT ROWID;

-- The key of each piece of content an individual wrote or read. A key one individual cached must
-- never open content for another: keyhive opens an unloaded document with a cached key alone.
CREATE TABLE kh_content_key (
      individual_id BLOB NOT NULL CHECK (length(individual_id) = 32)
    , doc_id BLOB NOT NULL CHECK (length(doc_id) = 32)
    , content_ref BLOB NOT NULL
    , sealed BLOB NOT NULL
    , nonce BLOB NOT NULL CHECK (length(nonce) = 12)
    , dek_id TEXT NOT NULL
    , dek_version INTEGER NOT NULL
    , PRIMARY KEY (individual_id, doc_id, content_ref)
) STRICT, WITHOUT ROWID;

-- The events an individual's replica holds waiting for a dependency, as received. The list is
-- per replica: two replicas sharing one would drop and resurrect each other's entries.
CREATE TABLE kh_pending_event (
      individual_id BLOB NOT NULL CHECK (length(individual_id) = 32)
    , digest BLOB NOT NULL CHECK (length(digest) = 32)
    , event BLOB NOT NULL
    , PRIMARY KEY (individual_id, digest)
) STRICT, WITHOUT ROWID;
