-- How often the nodes that drawers are followed by were replaced. The walk of the certificates reads
-- which drawers a page moves before it writes their rows, and checks that this did not move between.
CREATE TABLE big_cabinet_listing_follow (
    id INTEGER PRIMARY KEY CHECK (id = 0)
  , generation INTEGER NOT NULL
) STRICT;

INSERT INTO big_cabinet_listing_follow (id, generation)
VALUES (0, 0);

-- Until now a drawer was followed in one transaction and its rows written in the next, so a node that
-- stopped in between was left with a drawer that lists nothing. Walk again from the start, which
-- writes the missing rows.
DELETE FROM big_cabinet_listing_cursor;
