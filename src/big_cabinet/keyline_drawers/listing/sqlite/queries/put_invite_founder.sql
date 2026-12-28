-- name: put_invite_founder :exec
-- param: drawer Vec<u8>
-- param: group_id Vec<u8>
-- param: steward Vec<u8>
-- param: device Vec<u8>
INSERT INTO big_cabinet_invite_founders (
    drawer
  , group_id
  , steward
  , device
)
VALUES (
    :drawer
  , :group_id
  , :steward
  , :device
)
    -- A profile's drawer is hosted again for each invite it is presented to.
    ON CONFLICT (drawer) DO NOTHING;
