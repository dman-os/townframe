-- name: keyline_certificate_count :one
-- returns: certificates i64
SELECT count(*) AS certificates
  FROM keyline_certificates
