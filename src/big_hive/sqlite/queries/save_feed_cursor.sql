-- name: save_feed_cursor :exec
-- param: rev i64
INSERT INTO hub_feed_cursor (singleton, rev)
VALUES (1, :rev)
    ON CONFLICT (singleton) DO UPDATE
   SET rev = MAX(hub_feed_cursor.rev, excluded.rev)
