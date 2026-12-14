-- name: kv_exists :optional
-- param: cartridge_id String
-- param: bucket String
-- param: key String
-- returns: sequence i64
SELECT sequence
  FROM nodule_local_kv
 WHERE cartridge_id = :cartridge_id
   AND bucket = :bucket
   AND key = :key;
