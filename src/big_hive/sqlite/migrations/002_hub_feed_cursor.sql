-- The Hub's change-feed cursor: every feed row at or below `rev` has been settled, so a restart
-- resumes the feed after it. One row per hive (the table holds at most one, by the CHECK).
-- A save never moves it down: the Hub's cursor is monotone, and the upsert keeps it so even if
-- two saves were applied out of order.
CREATE TABLE hub_feed_cursor (
      singleton INTEGER NOT NULL PRIMARY KEY CHECK (singleton = 1)
    , rev INTEGER NOT NULL CHECK (rev >= 0)
) STRICT;
