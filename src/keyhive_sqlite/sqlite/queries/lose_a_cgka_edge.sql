-- name: lose_a_cgka_edge :exec
DELETE FROM kh_cgka_op_pred
 WHERE (doc_id, digest, predecessor) = (
        SELECT doc_id
             , digest
             , predecessor
          FROM kh_cgka_op_pred
         LIMIT 1
 )
