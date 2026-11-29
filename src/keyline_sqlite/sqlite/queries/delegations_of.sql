-- name: delegations_of :many
-- param: subject Vec<u8>
-- returns: digest Vec<u8>, audience Vec<u8>
SELECT digest
     , audience
  FROM keyline_certificates
 WHERE subject = :subject
