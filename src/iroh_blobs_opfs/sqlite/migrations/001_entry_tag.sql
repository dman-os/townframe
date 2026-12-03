-- One row per durable blob entry. `kind`: 0 complete, 1 partial, 2 virtual. A complete or partial
-- entry names its files by `file_id` (never by hash); a partial one also has the ranges it holds
-- (`bitfield`, postcard) and a virtual one its outboard and provider.
CREATE TABLE IF NOT EXISTS iroh_blobs_opfs_entry (
    hash BLOB PRIMARY KEY
  , kind INTEGER NOT NULL
  , size INTEGER NOT NULL
  , file_id INTEGER
  , bitfield BLOB
  , outboard BLOB
  , provider TEXT
);
-- `format`: 0 raw, 1 hash sequence.
CREATE TABLE IF NOT EXISTS iroh_blobs_opfs_tag (
    name BLOB PRIMARY KEY
  , hash BLOB NOT NULL
  , format INTEGER NOT NULL
);
