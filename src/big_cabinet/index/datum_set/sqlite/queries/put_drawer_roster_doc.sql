-- name: put_drawer_roster_doc :exec
-- param: drawer Vec<u8>
-- param: source String
INSERT INTO big_cabinet_drawer_roster_docs (drawer, source, active)
VALUES (:drawer, :source, 1)
    ON CONFLICT (drawer, source) DO UPDATE SET active = 1;
