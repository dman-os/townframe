-- Cursors are scoped by the local principal pulling alongside the peer, backend and part, so
-- two local identities on one node talking to the same peer never share or overwrite each other's
-- replay position.
--
-- Existing rows do not know which local identity wrote them. `zeroblob(32)` is not a valid
-- `keys.rs` `BlobKey` encoding (short keys start with `0x00` and are 34 bytes; long keys start
-- with `0x01` and exceed 33 bytes), so migrated rows never collide with real `local.blob()` keys
-- and each real identity starts cleanly from 0.
CREATE TABLE big_automata_peer_cursors_next (
      namespace_id INTEGER NOT NULL
    , local_id BLOB NOT NULL
    , peer BLOB NOT NULL
    , backend TEXT NOT NULL
    , part_key BLOB NOT NULL
    , cursor INTEGER NOT NULL
    , generation BLOB NOT NULL CHECK (length(generation) = 16)
    , PRIMARY KEY (namespace_id, local_id, peer, backend, part_key)
) STRICT, WITHOUT ROWID;

INSERT INTO big_automata_peer_cursors_next (namespace_id, local_id, peer, backend, part_key, cursor, generation)
SELECT namespace_id
     , zeroblob(32)
     , peer
     , backend
     , part_key
     , cursor
     , generation
  FROM big_automata_peer_cursors;

DROP TABLE big_automata_peer_cursors;
ALTER TABLE big_automata_peer_cursors_next RENAME TO big_automata_peer_cursors;
