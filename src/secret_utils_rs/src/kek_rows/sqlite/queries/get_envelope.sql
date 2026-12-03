-- name: get_envelope :optional
-- param: service String
-- param: name String
-- returns: envelope Vec<u8>
SELECT envelope
  FROM kek_secret
 WHERE service = :service
   AND name = :name
