-- name: move_key_pair_rows :exec
-- param: to_individual Vec<u8>
-- param: from_individual Vec<u8>
UPDATE kh_key_pair
   SET individual_id = :to_individual
 WHERE individual_id = :from_individual
