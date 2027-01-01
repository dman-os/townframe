-- name: record_command :exec
-- param: command_id String
-- param: kind String
-- param: request_digest Vec<u8>
-- param: actor_uuid String
-- param: doc_id String
-- param: detail_json String
-- param: heads_json String
-- param: done_at i64
INSERT INTO big_cabinet_commands
     ( command_id
     , kind
     , request_digest
     , actor_uuid
     , doc_id
     , placement
     , detail_json
     , state
     , heads_json
     , created_at
     , done_at
     )
VALUES ( :command_id
       , :kind
       , :request_digest
       , :actor_uuid
       , :doc_id
       , NULL
       , :detail_json
       , 'done'
       , :heads_json
       , :done_at
       , :done_at
       )
ON CONFLICT (command_id) DO NOTHING;
