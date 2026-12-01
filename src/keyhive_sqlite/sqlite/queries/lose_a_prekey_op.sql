-- name: lose_a_prekey_op :exec
DELETE FROM kh_prekey_op
 WHERE (individual_id, digest) = (
        SELECT individual_id
             , digest
          FROM kh_prekey_op
         LIMIT 1
 )
