-- Parts have incarnations (see `big_automata::part_store::Incarnation`): the identity of one life
-- of a part, minted by the store when the part is first ensured (a membership or a grant makes
-- it) and ended by `drop_part`, which deletes the part's row with the rest of its rows. Cursors
-- carry the incarnation of the peer's part they are a position in.
--
-- The tables are rebuilt instead of altered so that no column keeps a default: a part row is
-- never written without the incarnation the store minted for it.

CREATE TABLE big_automata_parts_next (
      namespace_id INTEGER NOT NULL
    , part_key BLOB NOT NULL
      -- the rev of the part's latest member row
    , latest_cursor INTEGER NOT NULL DEFAULT 0
      -- the 16 bytes of a UUID
    , incarnation BLOB NOT NULL CHECK (length(incarnation) = 16)
    , PRIMARY KEY (namespace_id, part_key)
) STRICT, WITHOUT ROWID;

-- The parts that exist now begin their first life here, under a fresh incarnation each.
INSERT INTO big_automata_parts_next (namespace_id, part_key, latest_cursor, incarnation)
SELECT namespace_id
     , part_key
     , latest_cursor
     , randomblob(16)
  FROM big_automata_parts;

DROP TABLE big_automata_parts;
ALTER TABLE big_automata_parts_next RENAME TO big_automata_parts;

-- A part's pending memberships, for `drop_part`.
CREATE INDEX big_automata_pending_by_part
    ON big_automata_pending (namespace_id, part_key);

CREATE TABLE big_automata_peer_cursors_next (
      namespace_id INTEGER NOT NULL
    , peer BLOB NOT NULL
    , backend TEXT NOT NULL
    , part_key BLOB NOT NULL
    , cursor INTEGER NOT NULL
    , generation BLOB NOT NULL CHECK (length(generation) = 16)
    , incarnation BLOB NOT NULL CHECK (length(incarnation) = 16)
    , PRIMARY KEY (namespace_id, peer, backend, part_key)
) STRICT, WITHOUT ROWID;

-- A stored cursor does not know which life of its peer's part it is a position in, and the zero
-- incarnation is none the peer ever minted: the part restarts from 0 once, at its next decision
-- (`PartLifecycle` law 10), and stores its real incarnation then.
INSERT INTO big_automata_peer_cursors_next (namespace_id, peer, backend, part_key, cursor, generation, incarnation)
SELECT namespace_id
     , peer
     , backend
     , part_key
     , cursor
     , generation
     , zeroblob(16)
  FROM big_automata_peer_cursors;

DROP TABLE big_automata_peer_cursors;
ALTER TABLE big_automata_peer_cursors_next RENAME TO big_automata_peer_cursors;
