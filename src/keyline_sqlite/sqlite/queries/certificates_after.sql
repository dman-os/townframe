-- name: certificates_after :many
-- param: after i64
-- param: limit i64
-- returns: seq i64, kind i64, digest Vec<u8>, subject Option<Vec<u8>>, audience Option<Vec<u8>>, revoke Option<Vec<u8>>, revoked_subject Option<Vec<u8>>
-- A revocation also names the subject of the delegation it withdraws, if the set holds it.
SELECT c.seq
     , c.kind
     , c.digest
     , c.subject
     , c.audience
     , c.revoke
     , d.subject AS revoked_subject
  FROM keyline_certificates AS c
  LEFT JOIN keyline_certificates AS d
    ON d.kind = 0
   AND d.digest = c.revoke
 WHERE c.seq > :after
 ORDER BY c.seq
 LIMIT :limit
