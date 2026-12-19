-- name: set_config_doc :exec
-- param: doc_id String
INSERT INTO nodule_config_doc
     ( singleton
     , doc_id
     )
VALUES ( 1
       , :doc_id
       )
ON CONFLICT (singleton) DO UPDATE
   SET doc_id = excluded.doc_id;
