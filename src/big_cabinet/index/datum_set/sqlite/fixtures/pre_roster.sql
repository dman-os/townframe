-- Retain the old walk cursor and slot memberships, as on the first boot
-- with a roster projection. No roster slots have been extracted yet.
DELETE FROM big_cabinet_roster_entries;
DELETE FROM big_cabinet_datum_set_ref_tags;
