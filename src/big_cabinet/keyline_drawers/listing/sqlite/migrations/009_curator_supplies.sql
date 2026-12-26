-- v8 allowed a curator's independent attestation to list another signer's
-- supply. Rejudge those rows even if no new certificates arrive. Keep the
-- previous signer and entry so an invalidated listing can lapse normally.
DELETE FROM big_cabinet_listing_cursor;
