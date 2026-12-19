-- name: applied_grants :many
-- returns: cartridge_id String, drawer_id String, access String
SELECT cartridge_id
     , drawer_id
     , access
  FROM nodule_applied_grants
 ORDER BY cartridge_id
        , drawer_id;
