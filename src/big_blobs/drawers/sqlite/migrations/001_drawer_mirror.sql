CREATE TABLE big_blobs_drawers (
       drawer_id TEXT PRIMARY KEY NOT NULL
) STRICT;

CREATE TABLE big_blobs_drawer_docs (
       drawer_id TEXT NOT NULL
     , doc_id TEXT NOT NULL
     , PRIMARY KEY (drawer_id, doc_id)
) STRICT;

CREATE INDEX big_blobs_drawer_docs_doc ON big_blobs_drawer_docs (doc_id);

CREATE TABLE big_blobs_drawer_inventories (
       drawer_id TEXT NOT NULL
     , name TEXT NOT NULL
     , doc_id TEXT NOT NULL
     , PRIMARY KEY (drawer_id, name)
) STRICT;

CREATE INDEX big_blobs_drawer_inventories_doc ON big_blobs_drawer_inventories (doc_id);
