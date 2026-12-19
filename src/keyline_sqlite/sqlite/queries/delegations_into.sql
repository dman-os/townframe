-- name: delegations_into :many
-- param: audience Vec<u8>
-- returns: digest Vec<u8>, issuer Vec<u8>, subject Vec<u8>, power i64
SELECT digest
     , issuer
     , subject
     , power
  FROM keyline_certificates
 WHERE audience = :audience
