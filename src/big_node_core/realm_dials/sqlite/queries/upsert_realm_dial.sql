-- name: upsert_realm_dial :exec
-- param: local_individual String
-- param: peer_identifier String
-- param: endpoint_addr String
-- param: contact_card String
INSERT INTO realm_dials (local_individual, peer_identifier, endpoint_addr, contact_card)
VALUES (:local_individual, :peer_identifier, :endpoint_addr, :contact_card)
ON CONFLICT (local_individual, peer_identifier)
DO UPDATE SET endpoint_addr = excluded.endpoint_addr, contact_card = excluded.contact_card
