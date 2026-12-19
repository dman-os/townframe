-- name: swap_key_pair_secret :exec
-- param: sealed_of Vec<u8>
-- param: nonce_of Vec<u8>
-- param: public_key Vec<u8>
UPDATE kh_key_pair
   SET sealed = (SELECT sealed FROM kh_key_pair WHERE public_key = :sealed_of)
     , nonce = (SELECT nonce FROM kh_key_pair WHERE public_key = :nonce_of)
 WHERE public_key = :public_key
