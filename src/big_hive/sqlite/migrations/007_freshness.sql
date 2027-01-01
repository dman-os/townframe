-- Document freshness and last full sync (ADR 2026-12-29-document-freshness-and-last-full-sync):
--
--   1. `hive_last_full_sync`: one row per (anchor peer, local identity) recording when the last
--      full sync round finished, so two local identities sharing a store keep separate progress
--      and restarts do not forget.
--   2. `hive_doc_freshness`: one row per document tree recording the anchor peer that delivered
--      its latest content and whether a passed/unmirrored change has marked it stale.
CREATE TABLE hive_last_full_sync (
      peer BLOB NOT NULL CHECK (length(peer) = 32)
    , local_id BLOB NOT NULL CHECK (length(local_id) = 32)
    , synced_at_ms INTEGER NOT NULL
    , PRIMARY KEY (peer, local_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE hive_doc_freshness (
      tree_id BLOB PRIMARY KEY CHECK (length(tree_id) = 32)
    , source_peer BLOB CHECK (source_peer IS NULL OR length(source_peer) = 32)
    , stale INTEGER NOT NULL CHECK (stale IN (0, 1)) DEFAULT 0
) STRICT, WITHOUT ROWID;
