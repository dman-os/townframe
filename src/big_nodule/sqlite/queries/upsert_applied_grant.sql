-- name: upsert_applied_grant :exec
-- param: cartridge_id String
-- param: drawer_id String
-- param: access String
INSERT INTO nodule_applied_grants
     ( cartridge_id
     , drawer_id
     , access
     )
VALUES ( :cartridge_id
       , :drawer_id
       , :access
       )
ON CONFLICT (cartridge_id, drawer_id) DO UPDATE
   SET access = excluded.access;
