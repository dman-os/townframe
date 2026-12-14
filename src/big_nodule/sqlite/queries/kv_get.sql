-- name: kv_get :optional
-- param: cartridge_id String
-- param: bucket String
-- param: key String
-- returns: value Vec<u8>
SELECT value
  FROM nodule_local_kv
 WHERE cartridge_id = :cartridge_id
   AND bucket = :bucket
   AND key = :key;
