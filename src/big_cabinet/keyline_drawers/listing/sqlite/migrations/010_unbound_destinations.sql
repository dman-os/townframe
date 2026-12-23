-- Pending invite attempts retain the bid destination, the target-standing collection contact, the
-- bid realm device and the attempt expiry so a bidder can resubmit or collect after restart
-- (ADR 085 section 1/4). Existing rows have none of these; an empty address list/card leaves the
-- attempt without a collectable destination.
ALTER TABLE big_cabinet_unbound_realms ADD COLUMN bid_addresses TEXT NOT NULL DEFAULT '';
ALTER TABLE big_cabinet_unbound_realms ADD COLUMN collect_card TEXT NOT NULL DEFAULT '';
ALTER TABLE big_cabinet_unbound_realms ADD COLUMN bid_device BLOB;
ALTER TABLE big_cabinet_unbound_realms ADD COLUMN bid_node_card TEXT NOT NULL DEFAULT '';
ALTER TABLE big_cabinet_unbound_realms ADD COLUMN expires_at_ms INTEGER;
