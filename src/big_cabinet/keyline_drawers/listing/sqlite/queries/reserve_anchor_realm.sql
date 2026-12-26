-- name: reserve_anchor_realm :exec
-- param: drawer Vec<u8>
-- param: descriptor Vec<u8>
-- param: realm Vec<u8>
INSERT INTO big_cabinet_anchor_realms (drawer, descriptor, realm)
VALUES (:drawer, :descriptor, :realm)
    ON CONFLICT (drawer) DO NOTHING;
