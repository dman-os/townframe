-- name: put_entry :exec
-- param: drawer Vec<u8>
-- param: doc Vec<u8>
-- param: doc_id String
-- param: kind String
-- param: state String
-- param: signer Vec<u8>
-- param: lapsed_at Option<i64>
INSERT INTO big_cabinet_listing_entries (drawer, doc, doc_id, kind, state, signer, lapsed_at)
VALUES (:drawer, :doc, :doc_id, :kind, :state, :signer, :lapsed_at)
ON CONFLICT (drawer, doc) DO UPDATE
   SET doc_id = excluded.doc_id
     , kind = excluded.kind
     , state = excluded.state
     , signer = excluded.signer
     , lapsed_at = excluded.lapsed_at;
