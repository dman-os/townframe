-- name: is_subject :one
-- param: subject Vec<u8>
-- returns: found bool
SELECT EXISTS (
         SELECT 1
           FROM keyline_certificates
          WHERE subject = :subject
       ) AS found
