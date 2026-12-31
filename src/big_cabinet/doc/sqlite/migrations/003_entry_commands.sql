-- SQLite cannot widen a CHECK in place. Keep the single command-id namespace,
-- including every pending command that boot recovery has yet to settle.
CREATE TABLE big_cabinet_commands_next (
    command_id TEXT PRIMARY KEY
  , kind TEXT NOT NULL CHECK (kind IN ('create', 'write', 'branch', 'merge', 'createDrawer', 'addEntry', 'removeEntry', 'createDrawerDoc'))
  , request_digest BLOB NOT NULL
  , actor_uuid TEXT NOT NULL
  , doc_id TEXT
  , placement TEXT
  , detail_json TEXT
  , state TEXT NOT NULL CHECK (state IN ('pending', 'committed', 'done'))
  , heads_json TEXT NOT NULL
  , created_at INTEGER NOT NULL
  , done_at INTEGER
) STRICT;

INSERT INTO big_cabinet_commands_next
SELECT command_id
     , kind
     , request_digest
     , actor_uuid
     , doc_id
     , placement
     , detail_json
     , state
     , heads_json
     , created_at
     , done_at
  FROM big_cabinet_commands;

DROP TABLE big_cabinet_commands;
ALTER TABLE big_cabinet_commands_next RENAME TO big_cabinet_commands;
