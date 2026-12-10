-- name: delete_realm_dial :exec
-- param: local_individual String
-- param: peer_identifier String
DELETE FROM realm_dials
 WHERE local_individual = :local_individual
   AND peer_identifier = :peer_identifier
