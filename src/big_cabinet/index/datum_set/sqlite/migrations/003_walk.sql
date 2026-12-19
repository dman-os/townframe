-- The worker follows the hive's automerge-heads part through a walk (`big_automata::kit::walk`)
-- and no longer keeps a cursor per document: its one position is this row. The per-document state
-- changed shape with it (no cursor, a `u64` key epoch), so every stored state is dropped; the
-- walk starts from 0 and projects each document again, which replaces its entries wholesale (a
-- projection with no previous state is a full one) and leaves the frontier and the entries
-- consistent with each other.
DELETE FROM big_cabinet_datum_set_docs;

CREATE TABLE IF NOT EXISTS big_cabinet_datum_set_walk (
    id INTEGER PRIMARY KEY NOT NULL CHECK (id = 0)
    , position INTEGER NOT NULL
) STRICT;
