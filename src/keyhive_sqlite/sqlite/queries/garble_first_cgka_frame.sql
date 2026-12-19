-- name: garble_first_cgka_frame :exec
UPDATE kh_cgka_op
   SET signed = X'00'
 WHERE seq = 1
