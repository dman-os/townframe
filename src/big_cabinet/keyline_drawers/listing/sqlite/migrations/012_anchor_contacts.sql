-- Freeze the founding proof before the device goes on the network. A fresh
-- export after admission may include the drawer graph, not just the proxy.
ALTER TABLE big_cabinet_anchor_realms ADD COLUMN proof TEXT;

-- A binding is private to one requester. Standing is always read from Keyline.
ALTER TABLE big_cabinet_anchor_intents ADD COLUMN binding TEXT;
ALTER TABLE big_cabinet_anchor_intents ADD COLUMN until_ms INTEGER;
CREATE INDEX big_cabinet_anchor_contacts ON big_cabinet_anchor_intents(until_ms);
