-- name: track_drawer :exec
-- param: drawer Vec<u8>
-- param: descriptor Vec<u8>
INSERT INTO big_cabinet_listing_drawers (drawer, descriptor)
VALUES (:drawer, :descriptor)
ON CONFLICT (drawer) DO UPDATE SET descriptor = excluded.descriptor;
