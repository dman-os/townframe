-- name: last_full_sync :optional
-- param: peer Vec<u8>
-- param: local_id Vec<u8>
-- returns: synced_at_ms i64
SELECT synced_at_ms
  FROM hive_last_full_sync
 WHERE peer = :peer
   AND local_id = :local_id
