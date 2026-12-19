-- name: copy_cgka_frame_over_first_row :exec
UPDATE kh_cgka_op
   SET signed = (SELECT signed FROM kh_cgka_op WHERE seq = 2)
 WHERE seq = 1
