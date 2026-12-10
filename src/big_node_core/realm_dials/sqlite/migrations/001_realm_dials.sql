CREATE TABLE realm_dials (
    local_individual TEXT NOT NULL
  , peer_identifier TEXT NOT NULL
  , endpoint_addr TEXT NOT NULL
  , contact_card TEXT NOT NULL
  , PRIMARY KEY (local_individual, peer_identifier)
) STRICT;
