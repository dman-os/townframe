-- Whether a fragment may cover (and so prune) the loose commits under it. The verdict is made
-- once, in the transaction that stores the fragment: its author held `Edit` or more over the
-- document in the Keyline at that moment. It is persisted because minimization runs again over
-- all stored rows on every save, and a fragment a relay signed must cover nothing then either.
-- A revoked writer's fragment keeps its verdict: it was valid when stored, and pruning is not
-- undone. Rows from before this column were stored under no such rule and keep covering.
ALTER TABLE sedimentree_fragments
  ADD COLUMN covers INTEGER NOT NULL DEFAULT 1 CHECK (covers IN (0, 1));
