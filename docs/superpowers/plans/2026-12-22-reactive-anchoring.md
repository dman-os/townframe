# Reactive anchoring replacement

Execute ADRs 080, 086 and 087 in the isolated laptop worktree. Invitations via a host and browser rollout follow this native proof.

- [x] Register the signed public and private datums. Prove gate acceptance, reference indexing and open vocabulary round trips in cabinet tests.
- [x] Replace descriptor endorsements with the manager roster and independent Shared announcements. Verify role changes and denial of unauthorized publication.
- [x] Replace SQL relationship state with private signed agreements, retaining frozen realm proofs and local keys. Exercise concurrent reservation, replay, conflicting terms, expiry and withdrawal.
- [x] Drive requester and host from keyed walks over current state. Check startup backfill, reference changes and removals; fence stale network results and never regrant revoked access.
- [x] Feed scoped reasons to the Dialer. Reconcile incoming host sessions, holdings, quotas and pin inventories independently; test blocked reads and standing changes.
- [x] Run local nextest anchoring, membership, discovery, quota and disjoint-time note/blob recovery tests, Clippy, SQL and guardrails. Record evidence and outstanding failures in the runtime ledger.

## Repeat the native proof

From the repository root on the laptop, run the selected suites serially. This bounds the number of simultaneous multi-node boots; it doesn't change nextest's deadlines.

```sh
nix develop --offline -c cargo nextest run --lib -j 1 --no-fail-fast \
  -p big_node -p big_node_core -p big_cabinet -p big_cabinet_core \
  -p big_hive -p big_hive_iroh -p big_blobs \
  -E 'test(anchoring) | test(keyline_drawers) | test(controlled_realm) | test(admission::tests::runtime) | package(big_hive_iroh) | test(lexicon_chain_declares) | test(inbound_plan) | test(invite::) | test(adopts_sibling_keys) | test(the_policy_filters) | test(after_a_revoke)'
nix develop --offline -c env SQLITE_RS_WEB_RULES=1 cargo nextest run --lib -j 1 \
  -p big_node -p big_cabinet \
  -E 'test(anchoring) | test(keyline_drawers::signed) | test(only_the_surviving_manager) | test(activation_requires_exact_grant)'
```

The [runtime ledger](../../scratch/nodule-runtime-ledger.md#reactive-chunk-2-replacement-2026-12-22-native) distinguishes the tested outcomes from subsequent browser and invitation work.
