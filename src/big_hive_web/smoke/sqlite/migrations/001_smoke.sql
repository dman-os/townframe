-- The table the browser smoke page writes to and reads back.
CREATE TABLE smoke (
    k TEXT PRIMARY KEY
  , v BLOB NOT NULL
);
