-- SQLite cannot widen a CHECK in place. Creates and branches now name a drawer instead of a
-- placement and commit with their row, so the rows an older build left for them mean nothing to this
-- one: they are dropped, and their command ids are free again.
CREATE TABLE big_cabinet_commands_next (
    command_id TEXT PRIMARY KEY
  , kind TEXT NOT NULL CHECK (kind IN ('create', 'write', 'branch', 'merge', 'createDrawer', 'addEntry', 'removeEntry', 'shareDoc', 'unshare', 'setRole', 'removeMember'))
  , request_digest BLOB NOT NULL
  , actor_uuid TEXT NOT NULL
  , doc_id TEXT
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
     , detail_json
     , state
     , heads_json
     , created_at
     , done_at
  FROM big_cabinet_commands
 WHERE kind NOT IN ('create', 'branch');

DROP TABLE big_cabinet_commands;
ALTER TABLE big_cabinet_commands_next RENAME TO big_cabinet_commands;
