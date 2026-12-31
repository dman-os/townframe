-- name: unresolved_commands :many
-- param: drawers i64
-- returns: command_id String, kind String, request_digest Vec<u8>, actor_uuid String, doc_id Option<String>, placement Option<String>, detail_json Option<String>, state String, heads_json String
-- into: crate::doc::sqlite::GetCommandRow
SELECT command_id
     , kind
     , request_digest
     , actor_uuid
     , doc_id
     , placement
     , detail_json
     , state
     , heads_json
  FROM big_cabinet_commands
 WHERE state != 'done'
   AND (
       (:drawers = 0 AND kind IN ('create', 'write', 'branch', 'merge'))
       OR (:drawers = 1 AND kind = 'createDrawer')
   )
 ORDER BY created_at;
