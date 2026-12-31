-- What a drawer lists is what its rosters state, projected beside the datums they are written in. The
-- listing derived from the certificates, its walk, and the list of drawers only that walk read go
-- away. A followed drawer is one whose nodes are kept.
DROP TABLE big_cabinet_listing_entries;
DROP TABLE big_cabinet_listing_cursor;
DROP TABLE big_cabinet_listing_follow;
DROP TABLE big_cabinet_listing_drawers;
-- Keyed by drawer and role, so that a descriptor naming another drawer's role node takes nothing from
-- the drawer that node belongs to.
DROP TABLE big_cabinet_listing_nodes;
CREATE TABLE big_cabinet_listing_nodes (
    drawer BLOB NOT NULL
  , role TEXT NOT NULL
  , node BLOB NOT NULL
  , PRIMARY KEY (drawer, role)
) STRICT;

-- A drawer's id is its descriptor's.
ALTER TABLE big_cabinet_realms DROP COLUMN descriptor;
ALTER TABLE big_cabinet_anchor_realms DROP COLUMN descriptor;
ALTER TABLE big_cabinet_own_profile DROP COLUMN descriptor;
