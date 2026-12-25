-- name: revocation_signers :many
-- param: subject Vec<u8>
-- param: audience Vec<u8>
-- returns: target Vec<u8>, issuer Vec<u8>
SELECT d.digest AS target
     , r.issuer
  FROM keyline_certificates AS d
  JOIN keyline_certificates AS r ON r.revoke = d.digest
 WHERE d.subject = :subject
   AND d.audience = :audience
   AND r.retain IS NULL
