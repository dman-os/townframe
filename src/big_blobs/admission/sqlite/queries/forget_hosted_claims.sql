-- name: forget_hosted_claims :exec
DELETE FROM big_blobs_mirror_claims
 WHERE owner GLOB 'anchor:*';
