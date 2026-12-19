-- The table of a second store sharing the database with the keyhive rows, for the test that
-- the two commit and roll back in one transaction.
CREATE TABLE other_store (
    id INTEGER PRIMARY KEY
);
