-- name: command_doc_id :one
-- param: command_id String
-- returns: doc_id String
SELECT doc_id
  FROM big_cabinet_commands
 WHERE command_id = :command_id
