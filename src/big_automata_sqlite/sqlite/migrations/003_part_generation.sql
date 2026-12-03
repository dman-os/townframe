-- The identity of a part's life is its generation (`big_automata::part_store::Generation`), and
-- the store has no generation of its own any more: data loss is covered per part. A recreated
-- store creates its parts with fresh generations, and after a restore from a backup
-- `remint_generations` gives every part a new one.

-- 002 called the column an incarnation.
ALTER TABLE big_automata_parts RENAME COLUMN incarnation TO generation;

-- The meta row keeps the rev of the last stamping commit and nothing else.
CREATE TABLE big_automata_meta_next (
      id INTEGER PRIMARY KEY CHECK (id = 1)
    , rev INTEGER NOT NULL
) STRICT;

INSERT INTO big_automata_meta_next (id, rev)
SELECT id
     , rev
  FROM big_automata_meta;

DROP TABLE big_automata_meta;
ALTER TABLE big_automata_meta_next RENAME TO big_automata_meta;

-- A cursor is a position among the rows of one life of the peer's part: its rev and that life's
-- generation, together and both required.
CREATE TABLE big_automata_peer_cursors_next (
      namespace_id INTEGER NOT NULL
    , peer BLOB NOT NULL
    , backend TEXT NOT NULL
    , part_key BLOB NOT NULL
    , cursor INTEGER NOT NULL
    , generation BLOB NOT NULL CHECK (length(generation) = 16)
    , PRIMARY KEY (namespace_id, peer, backend, part_key)
) STRICT, WITHOUT ROWID;

INSERT INTO big_automata_peer_cursors_next (namespace_id, peer, backend, part_key, cursor, generation)
SELECT namespace_id
     , peer
     , backend
     , part_key
     , cursor
     , incarnation
  FROM big_automata_peer_cursors;

DROP TABLE big_automata_peer_cursors;
ALTER TABLE big_automata_peer_cursors_next RENAME TO big_automata_peer_cursors;
