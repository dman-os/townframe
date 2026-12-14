-- Node-private. Revisions share their cartridge's state, not its neighbours'.
CREATE TABLE nodule_local_kv (
     cartridge_id TEXT NOT NULL
   , bucket TEXT NOT NULL
   , key TEXT NOT NULL
   , value BLOB NOT NULL
   , sequence INTEGER NOT NULL
   , PRIMARY KEY (cartridge_id, bucket, key)
   , UNIQUE (cartridge_id, bucket, sequence)
) WITHOUT ROWID;
