-- name: migration_table_exists :one
-- param: table_name String
-- returns: present bool
SELECT EXISTS(
        SELECT 1
          FROM sqlite_schema
         WHERE type = 'table'
           AND name = :table_name
       ) AS present
