-- name: put_drawer_roster_doc :exec
-- param: drawer Vec<u8>
-- param: source String
INSERT INTO big_cabinet_drawer_roster_docs (drawer, source)
VALUES (:drawer, :source)
    ON CONFLICT (drawer, source) DO NOTHING;
