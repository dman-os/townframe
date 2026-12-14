-- name: kv_list :many
-- param: cartridge_id String
-- param: bucket String
-- param: after i64
-- param: page i64
-- returns: key String, sequence i64
SELECT key
     , sequence
  FROM nodule_local_kv
 WHERE cartridge_id = :cartridge_id
   AND bucket = :bucket
   AND sequence > :after
 ORDER BY sequence
 LIMIT :page;
