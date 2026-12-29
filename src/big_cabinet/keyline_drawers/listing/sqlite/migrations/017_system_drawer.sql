-- Whether the drawer holds this node's own documents: its cartridges, their settings and grants, and
-- which of them are installed. Whoever can edit those decides what runs here, so it is never shared.
-- Until now they went to the default drawer. A default drawer from before keeps them, and is not
-- shared any more either.
ALTER TABLE big_cabinet_realms ADD COLUMN system INTEGER NOT NULL DEFAULT 0;

UPDATE big_cabinet_realms
   SET system = 1
 WHERE realm_default;
