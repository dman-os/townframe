-- name: flip_signature_byte :exec
-- param: audience Vec<u8>
UPDATE keyline_certificates
   SET signed = CAST(
        substr(signed, 1, length(signed) - 1)
        || CASE substr(signed, -1) WHEN x'00' THEN x'01' ELSE x'00' END
        AS BLOB
   )
 WHERE kind = 0
   AND audience = :audience
