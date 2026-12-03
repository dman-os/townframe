-- Opaque byte secrets by (service, name), each stored as a KEK `Envelope` (ADR 072): the browser
-- counterpart of the native keyring's entries.
CREATE TABLE kek_secret (
    service TEXT NOT NULL
  , name TEXT NOT NULL
  , envelope BLOB NOT NULL
  , PRIMARY KEY (service, name)
);
