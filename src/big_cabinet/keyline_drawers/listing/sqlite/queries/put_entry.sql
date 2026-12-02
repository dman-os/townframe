-- name: put_entry :exec
-- param: drawer Vec<u8>
-- param: doc Vec<u8>
-- param: kind String
-- param: state String
-- param: signer Vec<u8>
-- param: lapsed_at Option<i64>
INSERT INTO big_cabinet_listing_entries (drawer, doc, kind, state, signer, lapsed_at)
VALUES (:drawer, :doc, :kind, :state, :signer, :lapsed_at)
ON CONFLICT (drawer, doc) DO UPDATE
   SET kind = excluded.kind
     , state = excluded.state
     , signer = excluded.signer
     , lapsed_at = excluded.lapsed_at;
