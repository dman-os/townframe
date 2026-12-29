-- The one profile this node presents as its own person's (ADR
-- key-dids-and-a-referenced-profile-document). Its drawer is a throwaway one like an invite's: its
-- founder is in big_cabinet_invite_founders and all its keys are in the keyring.
CREATE TABLE big_cabinet_own_profile (
    only INTEGER PRIMARY KEY CHECK (only = 1)
    -- The individual whose key the profile's did:key spells.
  , person BLOB NOT NULL REFERENCES big_cabinet_invite_individuals(individual)
  , drawer BLOB NOT NULL REFERENCES big_cabinet_invite_founders(drawer)
  , descriptor BLOB NOT NULL
  , doc BLOB NOT NULL
) STRICT;
