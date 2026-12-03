-- name: bytes_lost :exec
-- param: digest String
UPDATE big_blobs_admission_pairs
   SET bytes = 0
     , dirty = 1
 WHERE digest = :digest
   AND bytes = 1
