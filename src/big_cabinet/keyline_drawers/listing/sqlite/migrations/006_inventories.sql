-- The blob inventories a followed drawer's descriptor names (ADR 073: an inventory is a Meta doc named in
-- the descriptor, not a listed entry). A write through a drawer is accepted for a doc the drawer lists or
-- one it names here, and the writing drawer of an inventory is this lookup. Rewritten whenever the
-- drawer is followed again, as the nodes are.
CREATE TABLE big_cabinet_listing_inventories (
    doc BLOB PRIMARY KEY
  , drawer BLOB NOT NULL
) STRICT;

CREATE INDEX big_cabinet_listing_inventories_drawer ON big_cabinet_listing_inventories (drawer);
