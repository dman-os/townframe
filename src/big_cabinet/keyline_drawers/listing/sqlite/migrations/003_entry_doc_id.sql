-- The doc of an entry in the form the datum-set index names it (`DocId` text), so a predicate over
-- the index joins the listing without decoding blobs. The listing is derived from the certificate
-- walk, so the rows and the cursor are dropped and the worker rebuilds them from position 0 with the
-- column filled.
DELETE FROM big_cabinet_listing_entries;
DELETE FROM big_cabinet_listing_cursor;

ALTER TABLE big_cabinet_listing_entries
    ADD COLUMN doc_id TEXT NOT NULL DEFAULT '';

CREATE INDEX big_cabinet_listing_entries_by_doc_id
    ON big_cabinet_listing_entries (doc_id, drawer);
