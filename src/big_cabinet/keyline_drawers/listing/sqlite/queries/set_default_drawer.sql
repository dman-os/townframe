-- name: set_default_drawer :exec
-- param: individual Vec<u8>
-- param: drawer Vec<u8>
-- param: descriptor Vec<u8>
INSERT INTO big_cabinet_default_drawers (individual, drawer, descriptor)
VALUES (:individual, :drawer, :descriptor)
ON CONFLICT (individual) DO UPDATE
   SET drawer = excluded.drawer
     , descriptor = excluded.descriptor;
