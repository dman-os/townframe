-- The part store. Keys (objects, parts, principals) are stored as order-preserving blobs: see
-- `keys.rs`. Every table is keyed so that the reads of `PartStoreServe` are index ranges.

-- One row: the rev of the last committed transaction that stamped anything, and the store's
-- generation (see `big_automata::part_store::Generation`): the identity of this log, the 16
-- bytes of a UUID. It is minted here, by the migration, so a database has a generation from
-- the moment it has a log and no open ever has to decide whether to mint. `mint_generation`
-- replaces it. A copy of the file carries it along, which is why a restore needs the
-- operator's mint.
CREATE TABLE big_automata_meta (
      id INTEGER PRIMARY KEY CHECK (id = 1)
    , rev INTEGER NOT NULL
    , generation BLOB NOT NULL CHECK (length(generation) = 16)
) STRICT;

INSERT INTO big_automata_meta (id, rev, generation) VALUES (1, 0, randomblob(16));

-- A namespace is a hard partition of the store (`big_automata_rpc_core::Namespace`): every part,
-- object, membership, pending row, grant, bucket and peer cursor below belongs to exactly one, and
-- the same key in two namespaces is two things. Its name is an NSID, which never leaves this
-- table: every row carries the small `namespace_id`, as the first column of its primary key and of
-- each index that starts with a part or an object key, so a read of one namespace is an index
-- range that never meets another's rows. `served` is what the store was opened with: a
-- local-only namespace (0) is refused to every remote by the store itself. The rev in
-- `big_automata_meta` is one for the whole database: a transaction that writes two namespaces
-- commits at one rev.
CREATE TABLE big_automata_namespaces (
      namespace_id INTEGER PRIMARY KEY
    , name TEXT NOT NULL UNIQUE
    , served INTEGER NOT NULL CHECK (served IN (0, 1))
) STRICT;

CREATE TABLE big_automata_parts (
      namespace_id INTEGER NOT NULL
    , part_key BLOB NOT NULL
      -- the rev of the part's latest member row
    , latest_cursor INTEGER NOT NULL DEFAULT 0
    , PRIMARY KEY (namespace_id, part_key)
) STRICT, WITHOUT ROWID;

CREATE TABLE big_automata_objs (
      namespace_id INTEGER NOT NULL
    , obj_key BLOB NOT NULL
    , payload TEXT NOT NULL CHECK (json_valid(payload))
      -- the payload's PayloadDigest, computed once when the payload was written
    , digest BLOB NOT NULL CHECK (length(digest) = 32)
      -- live memberships plus pending ones, maintained by every write that moves a membership,
      -- so the objects that are members of no part are one partial index range
    , part_count INTEGER NOT NULL DEFAULT 0
    , PRIMARY KEY (namespace_id, obj_key)
) STRICT, WITHOUT ROWID;

CREATE INDEX big_automata_objs_partless
    ON big_automata_objs (namespace_id, obj_key)
 WHERE part_count = 0;

-- The log's member rows, collapsed to the latest write: a removed member is a tombstone
-- (live = 0), kept so the removal reaches readers behind it. `buck` is the object's deepest
-- bucket index, so a bucket's members are one key range.
CREATE TABLE big_automata_members (
      namespace_id INTEGER NOT NULL
    , part_key BLOB NOT NULL
    , buck INTEGER NOT NULL CHECK (buck BETWEEN 0 AND 65535)
    , obj_key BLOB NOT NULL
    , live INTEGER NOT NULL CHECK (live IN (0, 1))
    , rev INTEGER NOT NULL
    , added_at INTEGER NOT NULL
    , PRIMARY KEY (namespace_id, part_key, buck, obj_key)
) STRICT, WITHOUT ROWID;

-- A part route: the part's rows past a rev, in (rev, key) order; dirt counts.
CREATE INDEX big_automata_members_by_part_rev
    ON big_automata_members (namespace_id, part_key, rev, obj_key);
-- An object route and an object's parts.
CREATE INDEX big_automata_members_by_obj_rev
    ON big_automata_members (namespace_id, obj_key, rev, part_key);
-- A namespace's whole log in rev order.
CREATE INDEX big_automata_members_by_rev
    ON big_automata_members (namespace_id, rev, obj_key, part_key);

-- Memberships added before the object had a payload: no log row, no bucket entry.
CREATE TABLE big_automata_pending (
      namespace_id INTEGER NOT NULL
    , obj_key BLOB NOT NULL
    , part_key BLOB NOT NULL
    , PRIMARY KEY (namespace_id, obj_key, part_key)
) STRICT, WITHOUT ROWID;

-- The stored grants of `SqliteAccessRows`, the stock access policy. Not part of the log: a
-- grant stamps no rev, a revocation deletes its row.
CREATE TABLE big_automata_access (
      namespace_id INTEGER NOT NULL
    , part_key BLOB NOT NULL
    , principal BLOB NOT NULL
    , level INTEGER NOT NULL CHECK (level BETWEEN 0 AND 3)
    , PRIMARY KEY (namespace_id, part_key, principal)
) STRICT, WITHOUT ROWID;

-- Each part's bucket summaries at every level, maintained by the write that moves a member.
-- `buck_id` is `BuckId`'s packed (level << 16 | index), so a range of ids is a range of
-- levels. The fingerprints are u64 wrapping sums stored as their i64 bit pattern.
CREATE TABLE big_automata_buckets (
      namespace_id INTEGER NOT NULL
    , part_key BLOB NOT NULL
    , buck_id INTEGER NOT NULL
    , changed_at INTEGER NOT NULL
    , live_count INTEGER NOT NULL
    , dead_count INTEGER NOT NULL
    , live_fp INTEGER NOT NULL
    , dead_fp INTEGER NOT NULL
    , PRIMARY KEY (namespace_id, part_key, buck_id)
) STRICT, WITHOUT ROWID;

-- The driver's `PeerCursors`, which stores a `PeerCursor`: the rev and the generation of the
-- peer's log it is a position in, together and both required. Last-write-wins: a write
-- replaces the row whatever its rev or generation.
CREATE TABLE big_automata_peer_cursors (
      namespace_id INTEGER NOT NULL
    , peer BLOB NOT NULL
    , backend TEXT NOT NULL
    , part_key BLOB NOT NULL
    , cursor INTEGER NOT NULL
    , generation BLOB NOT NULL CHECK (length(generation) = 16)
    , PRIMARY KEY (namespace_id, peer, backend, part_key)
) STRICT, WITHOUT ROWID;

-- The okv tables (`big_automata::okv`), in the same database as the part store so one write
-- transaction can stage both. A namespace is one okv table and owns its own rev counter, which
-- an `apply` bumps in the caller's transaction.
CREATE TABLE big_automata_okv_namespaces (
      namespace_id INTEGER PRIMARY KEY
    , name TEXT NOT NULL UNIQUE
    , rev INTEGER NOT NULL
) STRICT;

-- One row per key: the rev of the batch that last wrote it, and its value, NULL for a
-- tombstone. Keys are raw bytes: SQLite's blob order is the memcmp order of `Vec<u8>`.
CREATE TABLE big_automata_okv_entries (
      namespace_id INTEGER NOT NULL
    , key BLOB NOT NULL
    , rev INTEGER NOT NULL
    , value BLOB
    , PRIMARY KEY (namespace_id, key)
) STRICT, WITHOUT ROWID;

-- The paged reads: a namespace's rows in `(rev, key)` order.
CREATE INDEX big_automata_okv_entries_by_rev
    ON big_automata_okv_entries (namespace_id, rev, key);

-- Pruning: a namespace's tombstones by rev.
CREATE INDEX big_automata_okv_entries_tombstones
    ON big_automata_okv_entries (namespace_id, rev)
 WHERE value IS NULL;

-- The consumers holding tombstones back, and the rev each has gone past.
CREATE TABLE big_automata_okv_consumers (
      namespace_id INTEGER NOT NULL
    , consumer TEXT NOT NULL
    , cursor INTEGER NOT NULL
    , PRIMARY KEY (namespace_id, consumer)
) STRICT, WITHOUT ROWID;
