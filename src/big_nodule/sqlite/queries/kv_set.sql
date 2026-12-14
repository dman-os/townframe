-- name: kv_set :exec
-- param: cartridge_id String
-- param: bucket String
-- param: key String
-- param: value Vec<u8>
-- param: overwrite bool
-- A per-bucket continuation, not a global rowid that reveals writes by other cartridges.
INSERT INTO nodule_local_kv
     ( cartridge_id
     , bucket
     , key
     , value
     , sequence
     )
SELECT :cartridge_id
     , :bucket
     , :key
     , :value
     , COALESCE(MAX(sequence), 0) + 1
  FROM nodule_local_kv
 WHERE cartridge_id = :cartridge_id
   AND bucket = :bucket
ON CONFLICT (cartridge_id, bucket, key) DO UPDATE
   SET value = excluded.value
 WHERE :overwrite;
