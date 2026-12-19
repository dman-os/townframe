-- A sequence over the certificates: the cursor a walker keeps over the set (ADR 071).
--
-- `seq` is per certificate, delegations and revocations alike, assigned from
-- `keyline_meta.next_seq` by the insert that adds the row. A certificate that was already in the
-- set keeps the `seq` it had and its would-be ordinal is never used, so the stored values have
-- gaps and a cursor compares, it never counts. SQLite has one writer, so commit order is `seq`
-- order: a reader sees every `seq` up to some value and none above it, which is what makes
-- `seq > :cursor` a correct resume. Certificates are never pruned, so no cursor can fall behind a
-- floor.
--
-- The column has a default only because `ALTER TABLE` cannot add a NOT NULL column without one;
-- the insert always binds it, and the backfill below leaves no row at the default.
ALTER TABLE keyline_certificates ADD COLUMN seq INTEGER NOT NULL DEFAULT 0;

-- Existing rows get `1..n` in `(kind, digest)` order. That is not history, and is harmless: nothing
-- held a cursor before this column existed.
UPDATE keyline_certificates
   SET seq = ordered.n
  FROM (
        SELECT kind
             , digest
             , row_number() OVER (ORDER BY kind, digest) AS n
          FROM keyline_certificates
       ) AS ordered
 WHERE keyline_certificates.kind = ordered.kind
   AND keyline_certificates.digest = ordered.digest;

-- A page is `WHERE seq > :after ORDER BY seq LIMIT :n`; the index is what makes `seq` a key.
CREATE UNIQUE INDEX keyline_certificates_by_seq
    ON keyline_certificates (seq);

-- Revocations by `seq`, for `last_revocation`: the rows with a target, as the other partial
-- indexes of the table key on the column a query equates, not on `kind`.
CREATE INDEX keyline_revocations_by_seq
    ON keyline_certificates (seq)
 WHERE revoke IS NOT NULL;

-- The `seq` the next certificate gets, and the largest `seq` of a revocation (0 for none).
ALTER TABLE keyline_meta ADD COLUMN next_seq INTEGER NOT NULL DEFAULT 1;
ALTER TABLE keyline_meta ADD COLUMN last_revocation INTEGER NOT NULL DEFAULT 0;

UPDATE keyline_meta
   SET next_seq = (SELECT count(*) + 1 FROM keyline_certificates)
     , last_revocation = (SELECT coalesce(max(seq), 0) FROM keyline_certificates WHERE kind = 1)
 WHERE id = 1;
