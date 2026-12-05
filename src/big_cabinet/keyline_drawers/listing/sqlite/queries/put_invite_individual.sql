-- name: put_invite_individual :exec
-- param: individual Vec<u8>
-- param: frozen bool
-- param: served bool
INSERT INTO big_cabinet_invite_individuals (individual, frozen, served)
VALUES (:individual, :frozen, :served)
ON CONFLICT (individual) DO UPDATE
   SET frozen = excluded.frozen
     , served = excluded.served;
