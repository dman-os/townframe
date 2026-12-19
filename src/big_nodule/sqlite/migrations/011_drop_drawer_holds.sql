-- The service no longer holds drawers for cartridges or keeps a drawer of its own for config docs
-- (ADR 073: local actors act on capabilities, a grant is a recorded policy plus handle scopes), and
-- an applied drawer grant no longer carries a capability. The node's own config document is now
-- one document, recorded here.
DROP TABLE nodule_service_drawers;
DROP TABLE nodule_shared_config_drawer;
ALTER TABLE nodule_applied_grants DROP COLUMN capability_id;
CREATE TABLE IF NOT EXISTS nodule_config_doc (
     singleton INTEGER PRIMARY KEY CHECK (singleton = 1)
   , doc_id TEXT NOT NULL
);
