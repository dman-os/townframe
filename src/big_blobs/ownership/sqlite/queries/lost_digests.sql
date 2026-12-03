-- name: lost_digests :many
-- param: digest String
-- returns: digest String
SELECT :digest AS digest
 UNION
SELECT dependency.plaintext AS digest
  FROM big_blobs_byte_dependencies AS dependency
 WHERE dependency.digest = :digest
