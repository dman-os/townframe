-- name: keep_anchor_proof :exec
-- param: proof String
-- param: realm Vec<u8>
UPDATE big_cabinet_anchor_realms
   SET proof = :proof
 WHERE realm = :realm
   AND proof IS NULL;
