-- name: record_last_full_sync :exec
-- param: peer Vec<u8>
-- param: local_id Vec<u8>
-- param: synced_at_ms i64
INSERT INTO hive_last_full_sync (peer, local_id, synced_at_ms)
VALUES (:peer, :local_id, :synced_at_ms)
    ON CONFLICT (peer, local_id) DO UPDATE
   SET synced_at_ms = MAX(hive_last_full_sync.synced_at_ms, excluded.synced_at_ms)
