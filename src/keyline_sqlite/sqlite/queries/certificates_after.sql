-- name: certificates_after :many
-- param: after i64
-- param: limit i64
-- returns: seq i64, kind i64, digest Vec<u8>, subject Option<Vec<u8>>, audience Option<Vec<u8>>, revoke Option<Vec<u8>>
SELECT seq
     , kind
     , digest
     , subject
     , audience
     , revoke
  FROM keyline_certificates
 WHERE seq > :after
 ORDER BY seq
 LIMIT :limit
