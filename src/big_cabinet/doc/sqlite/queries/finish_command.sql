-- name: finish_command :exec
-- param: heads_json String
-- param: done_at i64
-- param: command_id String
UPDATE big_cabinet_commands
   SET state = 'done'
     , heads_json = :heads_json
     , done_at = :done_at
 WHERE command_id = :command_id
   AND state != 'done';
