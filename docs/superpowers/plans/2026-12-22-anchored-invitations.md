# Anchored invitations and collection

Implement ADRs 077 and 085 on the reactive anchorships of ADR 087. Test on the laptop; no deployment or merge.

- [x] `big_node/e2e/invites`: issue, stop issuer, open and submit, stop bidder, restart manager, approve, stop manager, restart bidder and read pre-admission content. Check host placement separately from activation.
- [x] `big_cabinet_core/invite` and drawer service: replace inline endpoints and claims with typed references. Keep the bearer envelope binary. Verify Lexicons and update CLI consumers.
- [x] `big_cabinet/keyline_drawers/realm/invites` and listing SQL: keep key locators and the invite document, not destination copies. Keep throwaway drawers out of the normal drawer list.
- [x] `invites` and `anchoring`: direct self-announcement or explicit host, bounded terms, separate bid offers and target anchor contacts, ordinary requester state and replay.
- [x] `invites/usher`, `manage`, `follow`, node transport: discover authorized bid grants as the usher, resolve the single bid, grant and copy the profile, verify and bind only the committed target. Watch referenced facts and retire expired work.
- [x] Verify direct sharing, isolation, expiry, ambiguity and mismatch controls, strict SQLite, Clippy, SQL, guardrails and formatting. Record any remaining limitations.

## Results (2026-12-22)

The strict selection below passed **41/41** in 742.421 s (896 tests outside the filter). Hosted issuer review took 125.374 s, second-manager review 134.814 s, and the link-holder and revocation case 180.488 s. With graph-only replication on the first connection, the mesh test failed before the fix because the pending route was gone; it passed in 9.600 s with descriptor-gated binding. All-target, all-feature Clippy passed for the five listed crates, as did listing SQL (14 migrations, 42 queries), guardrails lint, API and doctor, and Rust formatting.

## Proof boundary

The [native tests](../../../src/big_node/tests/invites/anchored.rs) use real Iroh sessions and on-disk restarts. Alice and Bob have no direct connection. Alice creates a note, places it and the invite, and stops. Bob opens and places his bid and stops. The manager reviews and commits while Bob is offline. Only after the host has the grant does the manager stop and Bob restart. Bob must bind the same offered group and read the original text. Comparing the host's heads to the writer's and checking its lack of a plaintext reader are **test observations**, not a new remote receipt service.

In the second-manager case Carol and Alice first sync the manager-only custody record. Carol uses the invite owner's credentials and the invite device card at a verified, explicitly referenced co-host address. Carol never needs the bidder's address. The common endpoint learns timing and can correlate the three agreements; it has three distinct drawer devices. Where hosts differ, this bootstrap is unavailable and another manager needs the public invite to learn the bulletin. Several managers reviewing simultaneously under the same usher key are not tested.

The negative hosted case waits until the host sees the grant and then sees it revoked. A separate link holder opens the bulletin while both participants are stopped. Bob reconnects and completes an authenticated Keyhive round before the test checks for stale standing. Each hosted case checks the direction of the actual collection session, not just the host's placement sessions. Bob may also have contacted the same host before approval; these are not proofs of a previously unseen device.

The [mesh test](../../../src/big_cabinet/keyline_drawers/invites/tests.rs) interrupts collection after certificate sync, before descriptor content arrives. It checks the remaining demand and starts a fresh follower. This is distinct from cutting power during a keyring write or restarting the entire node at that precise boundary.

Collection reads the retained local bulletin. The issuer updates it when verified contacts change to another nonempty selection. It does not publish a withdrawal of the last route, or automatically reconnect a disconnected bearer reader to retrieve a newer bulletin. Neither activation nor successful dialing is a receipt. These tests say nothing about browser persistence, public service availability or retention after expiry.

## Direct browser invitation (2026-12-23)

The [Chromium suite](../../../src/big_node_web/e2e/node.spec.ts) passed **6/6** with the debug Wasm worker. In separate browser contexts Alice issues a fragment link and Bob previews the title without holding the target drawer. Bob submits a bid and clears the fragment. Alice sees the bid and approves it. Bob reads the earlier note and writes a reply that Alice reads. Alice closes and Bob reloads from OPFS and reads both notes. The test uses the drawer service over the page port, not a ticket or admission-proof exchange. The WebSocket relay transports traffic; it does not store the drawer. Both browsers are online for admission. This does **not** establish hosted browser pickup or delivery of a previously unseen edit after the writer exits.

Two failures surfaced in the browser. Opening the link used a native-only clock; invitation waits and dial tasks now use `n0_future`. After bid attestation the follower repeatedly opened the retained bulletin without a network lease. Opening and closing the last handle toggled only `evictable`, yet each report notified the reader again, starving worker I/O. The hub still applies every status for shutdown but does not publish eviction-only changes. The [hub driver regression](../../../src/big_hive/tests/hub_driver.rs) saw the move counter increase twice before the fix and stay steady after it; the hub selection passed **51/51**.

```sh
nix develop --offline -c env TMPDIR="$TMPDIR" BIG_NODE_WEB_DEV=1 pnpm -C src/big_node_web run e2e --workers=1
nix develop --offline -c env TMPDIR="$TMPDIR" cargo nextest run --lib -p big_hive -E 'test(hub_driver::) | test(hub::tests::)'
```

After the browser fixes the strict SQLite rerun of the cabinet invitation, watch and dialer tests and all three hosted node cases passed **24/24** (521.746 s). The no-overlap and second-manager cases took 92.919 s and 152.933 s; isolation and revocation took 115.135 s.

## Native reproduction

Run from the repository root. Use one test slot to avoid counting laptop scheduler contention against the test timeouts.

```sh
nix develop --offline -c env SQLITE_RS_WEB_RULES=1 cargo nextest run --lib -j 1 --no-fail-fast -p big_cabinet -p big_cabinet_core -p big_node -p big_node_core -E 'test(invites::) | test(invite::) | test(invite_watches) | test(unbound_proxies) | test(dialer::tests) | test(anchoring::discovery) | test(discovery_has_no_selectors) | test(overlapping_sponsors_share_one_proxy_until_the_last_withdrawal) | test(strangers_can_reserve)' --no-capture
nix develop --offline -c cargo clippy --all-features --all-targets -p big_cabinet_core -p big_cabinet -p big_node_core -p big_node -p day_cli
nix develop --offline -c cargo x sql check src/big_cabinet/keyline_drawers/listing
nix develop --offline -c cargo x guardrails lint
nix develop --offline -c cargo x guardrails api --all --check
nix develop --offline -c cargo x guardrails doctor
nix flake check --offline "git+file://$PWD?rev=$(git rev-parse HEAD)"
```
