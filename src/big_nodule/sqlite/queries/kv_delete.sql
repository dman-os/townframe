-- name: kv_delete :exec
-- param: cartridge_id String
-- param: bucket String
-- param: key String
DELETE FROM nodule_local_kv
 WHERE cartridge_id = :cartridge_id
   AND bucket = :bucket
   AND key = :key;
