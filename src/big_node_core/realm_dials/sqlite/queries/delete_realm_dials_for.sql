-- name: delete_realm_dials_for :exec
-- param: local_individual String
DELETE FROM realm_dials
 WHERE local_individual = :local_individual
