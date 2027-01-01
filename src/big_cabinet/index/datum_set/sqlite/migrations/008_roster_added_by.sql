-- The device public key that signed the entry listing an item, so listEntries and
-- describeAccess can resolve it to the member proxy that holds it.
ALTER TABLE big_cabinet_roster_entries
    ADD COLUMN added_by TEXT;
