-- A signed or received value is identified by its digest, so keeping one that is already held must
-- carry the very bytes that are there. The stores keep it with an upsert that rewrites the row only
-- when the bytes differ (a row of identical bytes is left untouched, so re-keeping costs no write);
-- these triggers turn that rewrite into an abort. A conflict that carries different content is a
-- digest that does not identify its value, which is a bug in the caller or a corrupt row, and must
-- not be resolved by silently keeping either side.
CREATE TRIGGER kh_prekey_op_identity BEFORE UPDATE OF signed ON kh_prekey_op
WHEN NEW.signed IS NOT OLD.signed
BEGIN
    SELECT RAISE(ABORT, 'kh_prekey_op: a digest was kept again with different bytes');
END;

CREATE TRIGGER kh_cgka_op_identity BEFORE UPDATE OF signed ON kh_cgka_op
WHEN NEW.signed IS NOT OLD.signed
BEGIN
    SELECT RAISE(ABORT, 'kh_cgka_op: a digest was kept again with different bytes');
END;

CREATE TRIGGER kh_pending_event_identity BEFORE UPDATE OF event ON kh_pending_event
WHEN NEW.event IS NOT OLD.event
BEGIN
    SELECT RAISE(ABORT, 'kh_pending_event: a digest was kept again with different bytes');
END;
