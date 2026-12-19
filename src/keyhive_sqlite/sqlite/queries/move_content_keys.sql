-- name: move_content_keys :exec
-- param: to_individual Vec<u8>
-- param: from_individual Vec<u8>
UPDATE kh_content_key
   SET individual_id = :to_individual
 WHERE individual_id = :from_individual
