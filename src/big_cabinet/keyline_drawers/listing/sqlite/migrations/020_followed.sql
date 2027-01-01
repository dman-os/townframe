-- What a drawer lists is what its rosters state, projected beside the datums they are written in. The
-- listing derived from the certificates, its walk, and the list of drawers only that walk read go
-- away. A followed drawer is one whose nodes are kept.
DROP TABLE big_cabinet_listing_entries;
DROP TABLE big_cabinet_listing_cursor;
DROP TABLE big_cabinet_listing_follow;
DROP TABLE big_cabinet_listing_drawers;
DELETE FROM big_cabinet_listing_nodes
 WHERE role NOT IN ('drawer', 'curators', 'owners');
