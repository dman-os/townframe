-- name: put_own_profile :exec
-- param: person Vec<u8>
-- param: drawer Vec<u8>
-- param: descriptor Vec<u8>
-- param: doc Vec<u8>
INSERT INTO big_cabinet_own_profile (
    only
  , person
  , drawer
  , descriptor
  , doc
)
VALUES (
    1
  , :person
  , :drawer
  , :descriptor
  , :doc
);
