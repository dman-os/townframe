-- name: pending_events_all :many
-- param: individual_id Vec<u8>
-- returns: digest Vec<u8>, event Vec<u8>
SELECT digest
     , event
  FROM kh_pending_event
 WHERE individual_id = :individual_id
