-- name: record_command :exec
-- param: command_id String
-- param: kind String
-- param: request_digest Vec<u8>
-- param: actor_uuid String
-- param: doc_id String
-- param: detail_json Option<String>
-- param: state String
-- param: heads_json String
-- param: at i64
INSERT INTO big_cabinet_commands
     ( command_id
     , kind
     , request_digest
     , actor_uuid
     , doc_id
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
       , :detail_json
       , :state
       , :heads_json
       , :at
       , CASE WHEN :state = 'done' THEN :at END
       )
ON CONFLICT (command_id) DO NOTHING;
