-- The hive's own names for its views of documents. A document is told to the world by its keyhive
-- document id (which is also its sedimentree id: two hives must agree on a tree's name without
-- exchanging a registry), and to the machines inside this hive by a small integer, the `doc_id`: a
-- `DocId` of the Hub, the Document and the Write coordinator. That integer names a *view*: the
-- keyhive document as one of the hive's individuals acts on it, so a document that several
-- individuals hold has a row for each of them, and a machine for each.
--
-- `doc_id` is the rowid, so it is assigned in the order views were first registered, starting
-- at 1, and never reused (a row is never deleted: the tree rows the id names outlive a
-- forgotten view, and a reused id would name another view's tree). It is local: another
-- hive holding the same document has another `doc_id`, and nothing outside this database may
-- carry one.
CREATE TABLE hive_document (
      doc_id INTEGER PRIMARY KEY
    , keyhive_doc BLOB NOT NULL CHECK (length(keyhive_doc) = 32)
    , individual_id BLOB NOT NULL CHECK (length(individual_id) = 32)
    , UNIQUE (keyhive_doc, individual_id)
) STRICT;
