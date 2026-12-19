-- name: raise_last_revocation :exec
-- param: base i64
UPDATE keyline_meta
   SET last_revocation = coalesce(
           (SELECT max(seq)
              FROM keyline_certificates
             WHERE seq >= :base
               AND revoke IS NOT NULL)
         , last_revocation)
 WHERE id = 1
