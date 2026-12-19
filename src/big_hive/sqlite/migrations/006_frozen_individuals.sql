-- Shared custody individuals whose prekey state is fixed from import (ADR 077): an invite reader
-- carried in an invite link, or an invite usher held across managers. Several nodes open the same
-- individual from one `PrekeyBundle`, so none of them may expand or refill its prekeys on its own
-- (each node would generate a distinct prekey secret the other holders lack, and peers encrypting
-- to the new prekey would lock the other holders out).
--
-- A row here sets `prekey_floor = 0` on the individual's `KeyhiveBoundary` lane at open and across
-- restarts, suppressing background and piggybacked prekey refills.
CREATE TABLE hive_frozen_individual (
      individual_id BLOB PRIMARY KEY CHECK (length(individual_id) = 32)
) STRICT, WITHOUT ROWID;
