# Drawer moderation implementation plan

**Goal:** make Add the sole way to add a document, even after a delisting, without coupling clients to the roster.

**Spec:** ADR 079 §§2–4 (`origin/docs/adr-073-and-079:docs/adrs/079-keyline-drawer-listing-and-removal.md`). No new peer format, no document Admin grants. The subject stays the document, never the drawer's moderation namespace. Don't move listing into a second roster or touch the forge MVP.

**Approach:** Use the existing certificate store and the locked Hive plan. Relay records and signed references to their digests carry the decisions. Native authority and drawer standing are separate tests; neither the certificate sequence nor the time of receipt decides which records survive.

## Work and regression gates

- [x] `big_cabinet_core/drawer` and callers: test serialized commands and views; remove public attestation, certificate positions and internal roles. Check clients and API snapshots.
- [x] `keyline_sqlite/suite/direct.rs`: deliver two inert reversals before their target and verify the indexed signer query returns only those for the requested pair. Expose the query and set version through `big_hive/facade/certificates.rs`.
- [x] `big_hive/facade/plan.rs` and `keyhive_driver/hive.rs`: prove stale input refusal, rollback and delivery; allow a guarded plan to sign Relay records and reverse only observed Relay targets, never content supplies. Keep the memberships and records in the same transaction.
- [x] `big_cabinet/keyline_drawers/listing` and `host.rs`: test public Add under another signer's delisting, a missing route, repeated cycles and a concurrent unseen target. Judge by current signers of both sides. Preserve the target device's Read ceiling.
- [x] `members.rs`: test removal and rotation with surviving or lost routes, redundant seats and late decisions. Compare the observed set with effective powers inside the transaction, preserving only decisions that would lapse. Verify rollback on conflict.
- [x] Run targeted nextest, Cabinet suites, Clippy, SQL and guardrails. Record why the old tests missed the gaps in the lane ledger.
