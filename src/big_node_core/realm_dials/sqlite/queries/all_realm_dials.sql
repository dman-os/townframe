-- name: all_realm_dials :many
-- returns: local_individual String
-- returns: peer_identifier String
-- returns: endpoint_addr String
-- returns: contact_card String
SELECT local_individual, peer_identifier, endpoint_addr, contact_card
  FROM realm_dials
 ORDER BY local_individual, peer_identifier
