-- name: delegations_of :many
-- param: subject Vec<u8>
-- returns: digest Vec<u8>, issuer Vec<u8>, audience Vec<u8>, power i64
SELECT digest
     , issuer
     , audience
     , power
  FROM keyline_certificates
 WHERE subject = :subject
