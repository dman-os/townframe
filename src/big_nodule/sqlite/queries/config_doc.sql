-- name: config_doc :optional
-- returns: doc_id String
SELECT doc_id
  FROM nodule_config_doc
 WHERE singleton = 1;
