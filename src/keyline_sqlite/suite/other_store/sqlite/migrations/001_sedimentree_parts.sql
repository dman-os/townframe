-- The table of a second store sharing the database with the certificates (named for the
-- sedimentree store the hive puts beside them), for the test that the two commit and roll back
-- in one transaction.
CREATE TABLE sedimentree_parts (
    part TEXT NOT NULL
);
