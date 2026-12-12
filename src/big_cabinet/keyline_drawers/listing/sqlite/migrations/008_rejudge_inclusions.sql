-- Re-evaluate existing signals against independent access evidence, even on an
-- idle node. Preserve historical rows so invalidated listings can lapse normally.
DELETE FROM big_cabinet_listing_cursor;
