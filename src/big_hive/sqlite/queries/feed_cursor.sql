-- name: feed_cursor :one
-- returns: rev i64
SELECT COALESCE(MAX(rev), 0) AS rev
  FROM hub_feed_cursor
