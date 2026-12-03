-- The hive's own names for its documents. A document is told to the world by its keyhive
-- document id (which is also its sedimentree id: two hives must agree on a tree's name without
-- exchanging a registry), and to the machines inside this hive by a small integer, the `doc_id`: a
-- `DocId` of the Hub, the Document and the Write coordinator. That integer names a *document*,
-- one row and one Document machine per keyhive document however many of the hive's individuals
-- stand over it (which of them do is asked of Keyline when it matters, not recorded here).
--
-- `doc_id` is the rowid, so it is assigned in the order documents were first registered,
-- starting at 1, and never reused (a row is never deleted: the tree rows the id names outlive a
-- forgotten document, and a reused id would name another document's tree). It is local: another
-- hive holding the same document has another `doc_id`, and nothing outside this database may
-- carry one.
CREATE TABLE hive_document (
      doc_id INTEGER PRIMARY KEY
    , keyhive_doc BLOB NOT NULL UNIQUE CHECK (length(keyhive_doc) = 32)
) STRICT;
