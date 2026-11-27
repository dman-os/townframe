# test2 port catalogue (big_repo -> big_hive)

Status: Survey; the input to test2-coverage.md.
Owner: operator + test2 port lane
Updated: 2026-11-27
Scope: `src/big_repo/test2` against `src/big_hive`.

Survey of `~/scratch/wt-hub-driver` (read-only). Sources: `docs/scratch/big-hive-runtime.md` (10, 11-13), `big-hive-runtime-inventory.md`, `big-hive-design.md`, `big-repo-test-trim.md`, big_hive module docs, `src/big_node/e2e`.

## Reading guide

Destinations: **A** acceptance (tier 3, real iroh + subduction, on the big_hive facade), **L** law (checked after every tier-2 run), **G** generator (scenario shape becomes a tier-2 start configuration or weighted op), **P** pinned (deterministic named regression), **D** drop (big_hive removed the thing; line cited).

`n` is the number of tests in the row (table-driven cases count individually). Real total: 164 `#[test]` functions + 58 table cases (`table_tests!` in access_matrix: 6 offline, 24 group, 12 public, 12 doc-as-member, 4 no-grant) = about 222 (the "about 240" in the brief is this count plus the three stress `long_test`s' helpers). `git log` is no help for bug history: every file is squashed per PR (`bde5ad5b` "clean rewrite" and a few `fix: big_repo issues (#46)`), so bug names below come from the test's own doc comment.

"Needs" shorthand (what does not exist in big_hive yet):
- **MEM**: membership ops as a facade call (grant, revoke, downgrade, group create/add/remove, public, doc-as-member) over `LockedOp::Membership` (the machine and driver have it, `keyhive_driver/tests/locked.rs`; nothing above them).
- **CREATE**: `CreateDocument` locked op / facade create (with parents/coparents). Founding is "not a locked operation of the machine" today (`keyhive_driver.rs:130`).
- **SYNC**: the sync backend (subduction pull per sedimentree, durable outbox, held wants).
- **HUB**: Hub driver wired to real sessions/peers (being written).
- **KHN**: keyhive round driver + notification dispatch on a real transport ("not yet implemented in the new stack", design 2026-11-26).
- **INT**: interest API on the facade.
- **AUTH**: author filtering at read time (open in `runtime.md` 11 "Open, for the operator").
- **OBS**: an observation surface (tree heads, frontier, parked, keyhive snapshot) for oracles; test2 reads `doc_head_state` + `harness/keyhive.rs`.
- **CRASH**: crash at a `Commit` outcome (tier 2 only).
- **NODE**: big_node re-embedded on big_hive (`big_node` still depends on `big_repo`).
- **SUB**: `DocumentHandle::subscribe` (exists: `Notified{origin, heads}`, `document/driver.rs:326`).
- none = runs on what exists or on the facade basics (create/write/read).

Common to nearly every row: a facade `create/open/write/read` and `restart` (the Hub e2e has restart, `e2e/hub_driver.rs`).

## Catalogue

### access_matrix.rs (14 fns + 58 cases)

| id | test | exercises | dest | needs | n |
|---|---|---|---|---|---|
| AM1 | tier2_grant_{before,after}_content_{read,edit,admin} | direct agent grant at each level and timing; edit/admin holders write back, read holder materializes | G+L (A for before/read and after/edit) | MEM, SYNC, KHN | 6 |
| AM2 | tier2_group_grant_read_materializes_member, _group_grant_before_content_read | member of a granted group materializes | G+L | MEM, SYNC | 2 |
| AM3 | tier2_nested_group_edit_propagates_member_update | nested group edit, member's write reaches owner | G+L (A one representative) | MEM, SYNC | 1 |
| AM4 | tier2_sync_receipt_follows_its_rounds_content_apply | a sync receipt must not resolve before the round's content is applied (DocSyncRoundDone ordering) | D+L | none | 1 |
| AM5 | tier2_grant_after_content_while_offline_{read,edit} | grant made while partitioned, readable after reconnect | G+L | MEM, SYNC, PART | 2 |
| AM6 | tier2_no_grant_blocks_materialization | stranger never gets a Ready handle nor sedimentree heads | L+A | SYNC | 1 |
| AM7 | tier2_is_event_permitted_fail_closed_coverage | `is_event_permitted`: doc grant authorises exactly its events, unknown peer sees nothing | L | none (boundary `Eligible` exists, law 4) | 1 |
| AM8 | tier2_offline_agent_cases (seed, before/after, Read/Edit/Admin) | direct-agent matrix offline | G+L | as AM1 | 6 |
| AM9 | tier2_group_cases (access x timing x offline x nested) | group and nested-group matrix | G+L | MEM, SYNC | 24 |
| AM10 | tier2_public_grant_cases (offline x timing x access) | public grant gives any peer access | G+L | MEM, SYNC | 12 |
| AM11 | tier2_document_as_member_cases | doc as coparent/member of another doc (comment: concurrent chains can produce an invalid root proof, so introduced as coparent only) | G+L | MEM | 12 |
| AM12 | tier2_no_grant_cases | no grant: connected/offline x before/after | G+L | SYNC | 4 |

Removal of the matrix table into the generator is the main saving: every case above is a `(principal kind, access, grant timing, connectivity)` point.

### capability.rs (20)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| CP1 | tier6_downgrade_edit_to_read | revoke + re-grant lowers Edit to Read; later write refused | L+G | MEM |
| CP2 | tier6_deep_chain_transitive_access | A->B->C->D->doc, revoke D | L+G | MEM |
| CP3 | tier6_document_as_member, tier6_doc_as_member_two_hop_chain | doc grants a doc; chains of docs | G+L | MEM |
| CP4 | tier6_delegate_before_define | grant reaches a peer before the doc defines it | G+L (A: payload/membership race) | MEM, SYNC |
| CP5 | tier6_escalation_rejected, tier6_unauthorized_revocation_fails | non-admin grants higher / reader revokes reader: typed error, state unchanged | L (forbidden-op generator) + A (adversarial third node) | MEM, KHN |
| CP6 | tier6_duplicate_grant_idempotent | granting twice changes nothing | L+G | MEM |
| CP7 | tier6_revocation_preserves_prior_encrypted_content | revoked peer keeps what it already had | L | MEM |
| CP8 | tier6_stale_revoked_proof_rejected | revoked editor's stale write is not accepted | L | MEM, AUTH |
| CP9 | tier6_two_path_revocation | access via direct + group; revoking one path leaves the other | L+G | MEM |
| CP10 | tier6_offline_stale_write_after_revoke / tier6_concurrent_offline_write_survives_revoke (offline_revoke_scenario) | write causally after revoke is rejected; write concurrent with revoke survives | L+G (A one) | MEM, AUTH, PART |
| CP11 | tier6_regrant_after_revoke_new_epoch | revoke then regrant: new epoch, old content still readable | L+G | MEM |
| CP12 | tier6_concurrent_grant_revoke_causal (3 nodes) | concurrent grant/revoke converge causally | G+L | MEM, SYNC |
| CP13 | tier6_offline_downgrade_stale_write_rejected / tier6_concurrent_offline_write_survives_downgrade | as CP10 for Edit->Read | L+G | MEM, AUTH |
| CP14 | tier6_group_membership_unsynced_doc | group membership on a doc the peer never synced | G+L | MEM |
| CP15 | tier6_read_through_nested_group_no_escalation | nested group read never escalates to edit | L | MEM |
| CP16 | tier6_conflicting_grants_different_peers (4 nodes) | different peers issue conflicting grants; all converge | G+L | MEM, SYNC |

(16 rows, 20 tests: CP3, CP5, CP10, CP13 hold two each.)

### cgka.rs (17)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| CG1 | tier6_concurrent_member_add_and_offline_old_epoch_write_converges | add + offline old-epoch write: current readers get a decryptable entry point covering that head. This is the one checkpoint case the design keeps (`runtime.md` decision: checkpoints only for the concurrent-epoch gap) | A+L+G | MEM, SYNC, PART |
| CG2 | tier6_parented_document_handle_is_immediately_writable | create with parents, next commit works (PCS secret state) | P (parented create then write) | CREATE |
| CG3 | tier6_reopen_after_authority_grant_keeps_new_documents_writable, tier6_existing_governed_document_survives_grant_and_restart | private CGKA material survives restart after authority-group membership change | L ("after any restart every doc writable before is writable after") + G (restart point) | MEM, CREATE |
| CG4 | tier6_concurrent_pcs_updates_resolve_without_a_mint_loop | two admins rotate while partitioned; mint loop used to grow CGKA ops each cycle | P (mint loop) + L (CGKA op count bounded after drain, drain terminates) | MEM, SYNC |
| CG5 | tier6_group_doc_grant_then_add_user, tier6_same_group_multiple_docs, tier6_nested_group_propagates_cgka, tier6_multipath_dedup | adding a member to a governing group changes every governed doc's CGKA once | L | MEM, OBS |
| CG6 | tier6_history_inclusive_access, tier6_grant_after_content_explicit_frontier | member reads pre-membership history; delegation `after_content` equals the frontier at grant time | L | MEM, OBS |
| CG7 | tier6_group_add_checkpoint, tier6_structural_add_vs_checkpoint_update | eager checkpoint on group add. The checkpoint is removed (no `ensure_causal_coverage`, design) so these are D as written, their user-visible half (readable at once, next write needs no synthetic commit) is L | D (design: "No `ensure_causal_coverage`") + L | MEM |
| CG8 | tier6_multipath_strongest_access | two groups give Edit and Read: strongest wins, any order | L+G | MEM |
| CG9 | tier6_prekey_janitor_rotates_consumed_prekey_and_refills_pool | consumed prekey rotated, pool kept at floor | D (janitor loop dropped, inventory) + L (prekey pool never below floor after drain) | MEM, OBS |
| CG10 | tier6_prekey_janitor_survives_missed_add_window | Add admitted while the joiner was down, processed on next boot | D (durable janitor cursor gone; refill is a locked op) + G (CRASH during Add ingest) + L | CRASH |
| CG11 | tier6_joiner_reads_history_via_snapshot_but_not_prejoin_epochs | joiner reads history through the snapshot entry, cannot decrypt pre-join chunks directly | L (forward secrecy of pre-join roots) | MEM, OBS |

### conn_lifecycle.rs (8): the `BigRepoConnection` API is gone

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| CN1 | tier5_conn_two_live_conns_same_peer_both_sync, _stop_of_superseded_conn_keeps_replacement_alive, _cross_dial_registers_both_sides | peer-keyed hub: second connection replaces first; closing the old one must not kill the new; simultaneous dial | A+G (a dial/replace/cross-dial op in the tier-3 harness; transport-level so not simulable in tier 2) | HUB, SYNC |
| CN2 | tier5_conn_reconnect_churn_converges_each_cycle | connect/disconnect churn converges | G+L (A as part of stress) | HUB |
| CN3 | tier5_conn_sync_on_closed_conn_fails_fast, tier5_conn_double_stop_is_safe | manual `sync_doc_with_peer`/`stop` on a closed connection | D (API: manual per-peer sync removed; `cmd_closed` replaced by draining, `runtime.md` 13) + L ("no waiter outlives its session: a lost session resolves or cancels every waiter", hub law 9) | none |
| CN4 | tier5_conn_sync_after_close_is_queued_not_failed, tier5_conn_sync_ignores_establish_after_end | establishment loses command/event race to its own close; uses `hold_hub_events` seam | D (seam: test-only; `runtime.md` 106, inventory 80) + P at tier 1 (hub sim op order: `ConnEstablished` after `ConnLost` must not register) | none |

### convergence.rs (7)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| CV1 | tier4_repeated_sync_is_idempotent | re-sync changes no heads | L ("a quiet drain changes nothing") | SYNC |
| CV2 | tier4_new_data_breaks_convergence_then_restores_it, tier4_delta_sync_advances_only_the_new_frontier | delta sync: only the new frontier moves | L+A (add a "bytes/commits transferred" counter) | SYNC, OBS |
| CV3 | tier4_evicted_doc_can_sync_and_materialize_again | evict, then sync, then read | G (eviction between ops) + L (evict loses nothing) | SYNC |
| CV4 | tier4_fork_then_merge_preserves_decryption | offline fork, merge, both decrypt | A+G+L | SYNC, PART |
| CV5 | tier4_rapid_fire_then_idle_sync_converges_once | burst of writes then one sync converges | G (burst) + L | SYNC |
| CV6 | tier4_concurrent_edit_while_sync_in_flight | writes on both sides during a sync | G+L ("live equals committed", per-document order) | SYNC |

### edge.rs (25)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| ED1 | sync_interest_fetches_missing_bytes_without_manual_doc_sync | holding an interest fetches missing bytes with no manual call | A+L (every interest is eventually satisfied) | SYNC, INT, HUB |
| ED2 | tier9_closed_connection_errors_cleanly, tier9_interrupted_sync_retry_succeeds, tier9_duplicate_concurrent_sync_converges | manual sync calls against a closed/ duplicated connection | D (manual sync API) -> G (disconnect mid-sync, duplicate delivery) + A (interrupt/retry) | HUB, SYNC |
| ED3 | tier9_unauthorized_peer_no_plaintext_leak | peer with no grant gets refusal and no plaintext | A+L | SYNC |
| ED4 | tier9_missing_doc_sync_returns_unauthorized | nonexistent doc refused exactly as unauthorized | A+L (no existence oracle) | SYNC |
| ED5 | tier9_reconnect_preserves_live_handles | handles stay valid across connection loss | A+G+L | HUB |
| ED6 | tier9_dropped_content_apply_fails_sync_receipt | content that cannot reach a stopping worker must fail the caller | D (receipts and unbounded mailboxes gone: bounded mailboxes + commands, `runtime.md` 1) + L (Document law 5: no arrived commit is silently unapplied after drain) | none |
| ED7 | with_document_roundtrip_rehydrates_from_storage | write, evict, rehydrate equals | A+L | none |
| ED8 | tier9_r2_relay_sync_materializes_in_transient_worker, tier0_sync_diagnostics_do_not_create_worker, tier0_relay_never_creates_doc_worker_during_passive_sync_or_diagnostics | relay and diagnostics never start a Document | L (Hub law 5 "a keyhive epoch starts nothing" + Document law 8 "unreadable never hydrated") | SYNC, HUB |
| ED9 | tier9_r2_partial_decrypt_converges_after_upgrade | relay stores ciphertext; after upgrade it parks then unparks | A+G+L (parked has a reason that holds, wakes on epoch move) | MEM, SYNC, OBS |
| ED10 | tier9_r2_keyhive_admission_publishes_rematerialized_frontier | frontier published only after retry with newly admitted keys | L (`frontier_rev <= applied_rev <= known_rev`) + P (admission/publish order) | SYNC |
| ED11 | tier9_r2_live_handle_missing_key_does_not_kill_worker | live handle after downgrade; later content lacks key; write returns a transient error, worker survives | P (worker killed by missing key) + L (parked doc stays alive; write refused typed) | MEM, SYNC |
| ED12 | tier9_r2_racing_handle_acquisition | session delivers content while a handle is acquired | P (missed update race) + G (open racing delivery) | SYNC |
| ED13 | tier0_grant_doc_access_succeeds_on_unmaterialized_doc | grant on a doc not hydrated here | A (membership on a doc with no Document) | MEM |
| ED14 | tier9_put_doc_occupancy_check_prevents_overwrite | create over an occupied id must not overwrite. Test body is shallow (create, get, drop; never creates twice) | P (rewrite: second create with same id refused, content intact) + L | CREATE |
| ED15 | tier9_watch_connection_end_abortable_join_set_cleanup | join-set helper | D (internal plumbing of `lib.rs`; driver owns spawning, inventory `tasks.rs`) | none |
| ED16 | tier9_doc_worker_is_evicted_after_all_caller_leases_drop, tier9_stale_doc_worker_stopped_event_does_not_evict_fresh_worker, tier9_replaced_closed_worker_does_not_inherit_stale_leases | worker TTL/janitor, stale stop events and leases | D as written (runtime2 janitor; hub laws 1-2 and `e2e/hub_driver.rs` demand/TTL already cover it) + L ("at most one running Document per id; every stop was granted; none running after drain") | none |
| ED17 | tier9_keyhive_completion_defers_until_admission_watermark | caller told "reconciled" must not capture a stale head | P (stale head after reconcile) + L (a reconcile waiter resolves only after the admission projection reaches the round); tier 1 has hub law 9 | KHN |
| ED18 | tier9_quiescence_probe_restarts_over_coverage_routed_behind_it, tier9_quiescence_probe_fences_on_the_admission_head_captured_at_start | quiescence probe bugs | D (`runtime.md` 106 "test-only quiescence and freeze seams. A simulation reads 'no outstanding commands'"; hub law 10 for drain) | none |

(18 rows, 25 tests.)

### encryption.rs (7)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| EN1 | tier8_can_t_decrypt_before_joining | non-member cannot decrypt a stored blob | L+A | OBS |
| EN2 | tier8_postwrite_blob_decrypts_after_edit_grant | member decrypts post-grant writes (trim doc FLAG #5: fold `content_ref == postwrite head` here) | L | MEM |
| EN3 | tier8_checkpoint_ancestor_carries_pregrant_head | blob layout of the checkpoint written during `grant_doc_access` | D (checkpoint-on-grant removed; design "No `ensure_causal_coverage`") -> L history-inclusive (CG6) | none |
| EN4 | tier8_stored_blobs_encrypted | every stored blob has a 32-byte content_ref and no plaintext substring | L (scan every hive's SQLite after every run; cheapest, widest law) | OBS |
| EN5 | tier8_forward_secrecy_after_revoke | revoked peer cannot decrypt later content, keeps earlier | L | MEM |
| EN6 | tier8_decrypt_after_fork_and_merge | duplicate of CV4 | G+L (fold into CV4) | PART |
| EN7 | tier8_decrypt_after_archive_roundtrip | restart restores keyhive archive; history still decrypts | G (restart) + L | CRASH |

### ephemeral.rs (2)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| EP1 | tier9_ephemeral_roundtrip_between_two_nodes, tier9_ephemeral_filters_topic_and_sender | topic pub/sub over the subduction ephemeral switchboard; delivery is fire-and-forget so publish retries until delivered | A if the facade keeps ephemeral topics (inventory: "ephemeral switchboard stays as a native adapter"); D for change notification (design: "Ephemeral is not used for change notification"). **Operator decision needed.** Never tier 2 (fire-and-forget loss makes it a transport test) | HUB, facade ephemeral API |

### fragmentation.rs (1), freeze.rs (1)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| FR1 | tier6_fragmentation_convergence | force a boundary commit (hash with leading 0x00), fragment stored, converges, reloads | A+L+G (tier 2: expose a depth-metric knob so fragments are frequent; `e2e/fragments.rs` covers hydration at tier 1 only) | SYNC (fragments over the wire) |
| FZ1 | freeze_holds_commands_until_unfreeze | quiescence freeze/reopen | D (`runtime.md` 106, inventory 80) | none |

### keyhive_rpc.rs (4)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| KR1 | create_doc_emits_observable_keyhive_change_notification | `SubscribeKeyhiveChanges` RPC stream fires on create | D as written (RPC stream is big_repo's; replaced by `Notify`/`NotifyPeers`, boundary law 4) + L | KHN |
| KR2 | create_doc_notification_drives_peer_keyhive_convergence | no manual `sync_keyhive_with_peer`: notification alone converges the peer | A+L (every eligible connected peer converges after drain with no explicit round) | KHN, HUB |
| KR3 | pulled_keyhive_change_is_forwarded_across_line_topology | a puller forwards to its other peers; line topology converges | A+G (line) + L | KHN, HUB |
| KR4 | revocation_notification_reaches_the_revoked_member_without_manual_sync | revoked agent still hears events for itself | A+L (names both halves: revocation events emitted for a revoked agent, dispatcher attribution) | MEM, KHN |

### ladder.rs (10)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| LD1 | tier1_document_created_before_connection_replicates, _connected_document_replicates_and_preserves_head_parity, _connected_document_update_propagates_to_reader_after_first_replication, _reader_edit_propagates_back_to_owner | the basic rungs | A (first smoke) + L (head parity) | SYNC, MEM, HUB |
| LD2 | tier1_divergent_edits_converge_bidirectionally | concurrent edits both ways | A+G | SYNC |
| LD3 | tier1_noop_sync_emits_no_change_notification | no-op sync notifies nobody | L (subscriber hears exactly the committed-head moves) | SYNC, SUB |
| LD4 | tier1_closed_connection_then_reconnect_syncs_again, tier1_remote_restart_then_live_reconnect_preserves_document, tier1_offline_updates_catch_up | disconnect/restart/catch up | G+A | HUB, CRASH |
| LD5 | tier1_long_history_rehydrate_mutate_diverge_and_reopen | long history (fragments), rehydrate, mutate, diverge, reopen | A+G (largest single value: exercises fragments, rehydrate and divergence together) | SYNC |

`src/big_node/e2e/ladder.rs` (14 tests) already ports this ladder at user level (notes, blobs, mesh) on big_repo; the big_hive ladder should be that file re-embedded.

### notifications.rs (13)

big_hive's `Notified` is `{origin: Local|Remote, heads}` per `DocumentHandle::subscribe` (broadcast; slow subscribers lose oldest). It has no patches, no path filter, no `DocCreated`, no head-only family.

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| NT1 | tier7_doc_id_filter | per-doc listener only hears its doc | L (subscription is per handle) | SUB |
| NT2 | tier7_path_prefix_filter, tier7_nested_path_prefix_filter, tier7_local_mutations_notification_batching | patch/path-level filtering and patch order | D unless the facade offers patches (`Notified` has heads only). **Operator decision**; if kept they belong to whichever layer supplies patches (cabinet) | decision |
| NT3 | tier7_origin_filter_remote, tier7_bidirectional_sync_origin_correctness | Local for own write, Remote for peer's, right doc | L+A | SYNC, SUB |
| NT4 | tier7_noop_mutation_emits_nothing, tier7_repeated_sync_no_duplicate_notification | no-op write / re-sync: nothing | L | SUB |
| NT5 | tier7_local_mutation_emits_doc_changed | local write notifies origin Local after commit only | L (Document law 1: listeners told of committed heads only; `document/sim.rs:342`) | SUB |
| NT6 | tier7_no_live_handle_remote_mutation | no handle: no Document, no notification; content readable on next open | L (+ pin "hydrate on start" exists in `e2e/hub_driver.rs`) | SYNC |
| NT7 | tier7_doc_created_heads_only | `DocCreated` heads-only event | D (family removed, `big-repo-test-trim.md` 5; `Notified` has no creation event) | none |
| NT8 | tier7_listener_removal_before_mutation | dropped registration hears nothing | D (broadcast receiver drop is std behaviour; no registration object) | none |
| NT9 | tier7_local_mutation_quiescence_keyhive_state_and_notification | quiescence barrier then state + notification | D (quiescence, `runtime.md` 106) | none |

### restart.rs (12)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| RS1 | tier5_{remote_restart,offline_updates,reopen_no_sync,reopen_sync}_{membership_first,payload_first} (8) | restart point x delivery order matrix; membership-first vs payload-first | G (restart point, delivery order are ops) + L (restart is observationally idempotent: observation after reopen-no-sync equals before; converge after) + A (remote_restart x2, reopen_sync x1) | HUB, SYNC, CRASH |
| RS2 | tier5_both_endpoints_restart_preserve_document | both hives restart | G+L | CRASH |
| RS3 | tier5_restart_after_local_write_delivers_on_reconnect | committed write survives restart and is delivered after | G+L ("a committed write is durable and eventually served") + P (outbox/serving after restart) | CRASH, SYNC |
| RS4 | tier5_remote_restart_notification_propagates_existing_doc_update, _new_doc_membership | after restart, change and membership propagate by notification alone (barrier is a change listener) | A (notification-driven, no manual sync) | KHN, SUB, HUB |

### revocation.rs (5)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| RV1 | tier6_revoke_uses_authoritative_frontier_and_removes_access | revoke at the explicit frontier removes access | L+A | MEM, OBS |
| RV2 | tier6_revoked_member_write_is_rejected_locally | fully revoked member's write rejected at commit, no ghost commit survives, reopen shows last state | L (every refused write leaves nothing, Write-coordinator law) + A | MEM |
| RV3 | tier6_stale_reader_sync_is_rejected_unauthorized_by_remote | reader with stale keyhive reaches the remote; remote refuses at the wire | A+L (serving side enforces its own Keyline) | MEM, SYNC |
| RV4 | tier6_remote_unauthorized_backend_must_not_ack_as_noop | remote rejection must not settle the cursor as a no-op; regrant of the unchanged doc must produce fresh work | P (rejection acked as noop, regrant never refetched) + A. Note comment: reschedule is the intentional big_sync/keyhive race (AGENTS.md) | SYNC, MEM |
| RV5 | tier6_remove_member_from_group_withdraws_the_membership | removing a group from a group revokes the delegation and rotates governed docs | L+G | MEM |

### stress.rs (3)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| ST1 | long_test_..._tier10_stress_4_editor_converges, ..._3_editor_1_relay_converges, ..._offline_transfer_converges | `big_sync::stress_support::run_randomized_stress`: seeded phases of create/mutate/grant, topology churn, restarts, one relay; settle then compare durable frontiers | G (this is the tier-2 generator's ancestor; its op list is create, edit, grant, stop/start, partition/heal, see also `big_node/e2e/stress.rs`) + A (nightly at tier 3) | HUB, SYNC, MEM, CRASH |

### topologies.rs (15)

| id | test | exercises | dest | needs |
|---|---|---|---|---|
| TP1 | tier3_relay_replication, tier3_pull_only_relay_does_not_materialize, tier3_read_only_relay_materializes_without_edit_access | relay (Relay-only) stores ciphertext, never materializes; Read relay may | A+L (a relay holds ciphertext only; materialized parity only among readers) | MEM, SYNC |
| TP2 | tier3_line_replication, tier3_line_private_reader_keyhive_propagates_through_relay, tier3_star_replication, tier3_triangle_replication, tier3_partial_mesh_replication | topology shapes; private reader's grant crosses a relay | G (line, star, triangle, cycle) + L (sedimentree-head parity across all nodes incl. relays) + A (line-through-relay) | KHN, SYNC |
| TP3 | tier3_partition_then_heal, tier3_partial_mesh_partition_heal | partition then heal converges | G+L | PART |
| TP4 | tier3_duplicate_delivery_harmless | same doc via two paths: no duplicate commits, no divergence | G (duplicate op) + L | SYNC |
| TP5 | tier3_opposite_order_membership_payload | C gets payload before membership | G+L+A | KHN, SYNC |
| TP6 | tier3_store_and_forward_relay | relay holds updates while reader absent; reader later gets all | A+G | SYNC |
| TP7 | tier3_late_peer_learns_grant_after_partition_heal, tier3_late_peer_learns_public_grant_after_partition_heal | partition, publish, grant, heal: reader must learn the grant (bisect legs name whose bookkeeping withheld it); public-grant variant "insufficient access to fetch" | P (grant withheld after heal; keep bisect legs as diagnostics) + G | KHN, MEM, SYNC |

## Summary

### 1. Counts by destination

Counted per test, a test with several destinations is counted under each (so totals exceed 222). "Primary" is the first-listed destination.

| dest | tests (any) | primary |
|---|---|---|
| A | 83 | 36 |
| L | 168 | 78 |
| G | 138 | 66 |
| P | 19 | 11 |
| D | 52 | 31 |

(Computed by hand from the `n` and dest columns; treat as +/- 3. Group counts: the 58 matrix cases and the 11 restart/convergence/conn cases are mostly G+L, which is why G is large.)

Rows that are pure D (no surviving check beyond a law named in the row): AM4, CN3, CN4 (the manual-sync API half), ED6, ED15, ED16, ED18, EN3, FZ1, CG7 (eager-checkpoint half), CG9/CG10 loops, KR1 (RPC half), NT7, NT8, NT9, NT2 (pending).

### 2. The laws (tier-2 oracle), deduplicated

Existing machine laws already cover the starred ones at tier 1 (Document, Hub, Coordinator, Keyhive boundary); tier 2 re-checks them across hives, with real SQLite and keyhive.

| law | from |
|---|---|
| L1. A peer reads exactly what its Keyline standing allows (effective access = strongest over all paths; never escalates; revocation removes it; downgrade lowers it) | AM1-3, AM5, AM8-12, CP1-3, CP9, CP15, CP16, CG8, RV1, RV3 |
| L2. A principal without standing never sees plaintext or sedimentree heads of the doc, and a missing doc is refused as an unauthorized one (no existence oracle) | AM6, ED3, ED4, EN1 |
| L3. Session eligibility fails closed: a session is told only events its principal may see; never its own events back; never twice* | AM7, KR1-KR4 |
| L4. Notification-driven convergence: after a quiet drain every eligible connected peer has every event with no explicit round | KR2-KR4, RS4 |
| L5. After a quiet drain every pair of hives agrees on each document both may read: sedimentree-head parity on every hive incl. relays, materialized-head parity among readers | LD1, TP1-TP5, CV1-CV6, CP12 |
| L6. Idempotence: a second drain, a duplicate delivery, a re-sync, a no-op write changes no heads and fires no notification | CV1, CV5, TP4, NT4, LD3, CP6 |
| L7. Live equals committed; per-document write order; a refused or failed write leaves nothing (no ghost commit); all-or-nothing plans* | CV6, RV2, ED11, ED14, CP5 |
| L8. Frontier: `frontier_rev <= applied_rev <= known_rev`; a readable doc is never left stale with nothing in flight or parked; a parked doc has a reason that still holds and wakes on its epoch move* | ED9, ED10, ED12 |
| L9. Unreadable documents are never hydrated; relays and diagnostics start no Document; no Document starts because keyhive changed* | ED8, NT6 |
| L10. Evict/restart loses nothing: observation after a restart (no sync) equals the observation before; every doc writable before is writable after; every committed write is eventually served | CV3, ED7, CG3, RS1-RS3, EN7 |
| L11. No arrived commit is silently unapplied after drain; no waiter outlives its session; drain ends exactly when nothing is in flight* | ED6, CN3, ED17, ED18 |
| L12. Causal authorization: a write concurrent with a revoke/downgrade survives, a write causally after it is not accepted (needs AUTH) | CP8, CP10, CP13 |
| L13. History inclusive and forward secret: a member reads everything up to its grant frontier, a joiner cannot decrypt pre-join epochs directly, a revoked peer cannot read content after its revoke and keeps content before | CG6, CG11, CP7, EN2, EN5 |
| L14. Every stored blob is ciphertext with a 32-byte content_ref and contains no plaintext; relays hold only ciphertext | EN1, EN4, TP1 |
| L15. CGKA terminates: after a drain the CGKA op count is stable (no mint loop) and a concurrent-epoch gap leaves a decryptable entry point for current readers | CG1, CG4, CG5 |
| L16. Prekey pool is at or above its floor after any drain, and no consumed prekey is still published | CG9, CG10 |
| L17. A reconcile waiter resolves only once the admission projection covers the round (never a stale head) | ED17, AM4 |
| L18. A subscriber hears exactly the committed-head moves of its document, in order, with correct origin, once per real change | NT1, NT3-NT6, LD3 |
| L19. Forbidden operations (non-admin grant/revoke, escalation) return a typed refusal and change no state | CP5 |
| L20. At most one running Document per id; every stop was granted; none running after drain* | ED16, CV3 |

### 3. Proposed acceptance set (tier 3, real iroh + subduction)

Ordered by value for a full-stack run; the first four are the minimum.

1. **First smoke** (below): create, write, sync, read, revoke.
2. **Ladder** (LD1, LD2, LD4, LD5): re-embedded `big_node/e2e/ladder.rs`; LD5 (long history, fragments, rehydrate, diverge, reopen) is the single richest rung.
3. **Authorization at the wire** (RV3, ED3, ED4, AM6, CP5): serving side enforces its own Keyline; stranger/stale reader/escalator over real transport.
4. **Notification-only convergence** (KR2-KR4, RS4, TP5): no manual rounds, line through a relay, revoked member hears its own revocation.
5. **Partition/heal and late grant** (TP6, TP7, RV4): pinned shape of the "grant withheld after heal" and "rejection acked as noop" bugs, keeping the `bisect_*` legs as the failure diagnostics.
6. **Relay** (TP1 and `big_node/e2e/relay.rs`): ciphertext only; reader behind a relay while owner offline.
7. **Concurrent-epoch gap** (CG1) and offline revoke/downgrade (CP10, CP13) once AUTH lands.
8. **Restart matrix subset** (RS1 x 3 cells), connection replacement/cross-dial (CN1), reconnect keeps handles (ED5), interest fetch (ED1).
9. **Fragments over the wire** (FR1), **fork-merge** (CV4), **ephemeral** (EP1, if kept).
10. **Seeded stress** (ST1) as a nightly, not per PR.

#### First full-stack smoke

Two `big_node`-style instances A and B, each a big_hive hive on its own SQLite, real iroh, real subduction.

1. Boot A, B; exchange contact cards (identity = endpoint key, as in `big_node/e2e/peers.rs::the_endpoint_key_is_the_keyhive_identity`).
2. A creates a doc and writes `title=hello`.
3. A grants B Read (MEM); wait for the notification to land (KR2) and B's interest fetch to complete (ED1).
4. B reads `title == hello`; assert L5 (heads parity), L14 (A's and B's stored blobs are ciphertext).
5. A writes `title=second`; B subscribes before and hears exactly one `Remote` notification (L18).
6. A revokes B; A writes `secret=x`; sync; B cannot read `secret` and B's stored blobs for it are undecryptable (L1, L13); B retains `title`.
7. Restart B on the same DB: observation unchanged (L10).

What is missing to run it today: (a) a facade with create/open/write/read over the Document and Write-coordinator drivers (the e2e `World` stands in); (b) CREATE (the founding locked op, `keyhive_driver.rs:130`); (c) MEM as a facade call (machine exists); (d) the Hub driver with real sessions and dial, and the sync backend (SYNC) that moves commits and content between hives; (e) KHN: keyhive rounds plus notification dispatch driven over the real transport ("not yet implemented", 2026-11-26 decision); (f) interest on the facade (INT); (g) an observation surface for heads and stored blobs (OBS); (h) restart of a hive with a fresh embedder (the Hub e2e `restart` exists, the facade one does not). Steps 1-4 need (a)-(g). Steps 5-7 add SUB (exists) and AUTH is not needed for this form (no concurrent writes).

### 4. What test2's harness does, and what to reuse

| piece | does | tier 2 | tier 3 |
|---|---|---|---|
| `harness/topo.rs` (1178) `Node`, `Pair`, `Topo`, `ShutdownGuard`, `StorageConfig` | boots real repos with hand-wired iroh endpoints, `connect`/`disconnect`/`restart_left/right`, `boot_persistent`, `boot_ungranted`, `Topo::boot_line/star/triangle/relay`, RAII teardown, `REPLAY_HOLD_MS` client knob | replace: a simulated network + seeded executor (`runtime.md` 10); keep the *vocabulary* (pair/line/star/triangle/relay, ungranted boot) as starting configurations | rewrite on big_node's `Cluster`/`Topology` edge list (`big_node/e2e/harness.rs`, already refuses to reuse test2's `Node`). Keep `ShutdownGuard` idea; drop the replay-hold workaround (it exists for a parked long-poll invisible to quiescence) |
| `fixtures.rs` (517) `agent_of`, `grant_and_propagate`, `go_offline`, `sync_doc_expect_ready`, `wait_for_network_rest` | one `sync_*` call per barrier, no retry loops ("a missed post-condition surfaces as an Err") | replace: ops + drain ("no outstanding commands") | replace `sync_*` barriers with conditions (`until(...)`, as `big_node` waits on conditions not time); keep the no-retry principle for assertions after drain |
| `heads.rs` `tier0_invariants`, `assert_sedimentree_parity`, `assert_materialized_parity_handles` | the Tier 0 flake detector: sedimentree parity incl. relays, materialized parity among readers, run after every scenario | **reuse as the oracle** (L5), reading hive state through OBS | reuse as post-drain assertion |
| `keyhive.rs` `document_snapshot` (CGKA op hashes, frontier, delegation/revocation heads, members) | keyhive-side fingerprint | reuse for L13, L15, L16, and as the convergence fingerprint | reuse for failure dumps |
| `converge.rs` | repeats full sync rounds until a whole round changes no node's fingerprint (the product mints follow-up facts: CGKA ops, checkpoints, seating ops, so a hand-ordered script flakes), bounded rounds, non-convergence is a finding | replace with the quiet drain (explicitly fixed point, deterministic); keep the fingerprint idea | keep as-is: tier 3 has no drain, so a fixed-point loop over a real transport is the right settle |
| `dump.rs`, `log_nickname.rs` | per-node diagnostics, nickname registry | reuse (nicknames in sim traces, `SIM_TRACE`) | reuse; `big_node` already copied `Nicknames` |
| `stress.rs` fixture over `big_sync::stress_support::run_randomized_stress` | seeded phased mutation with topology churn, `report_settle_stall`, `settle_diff` | the generator template (ops, weights, phases) | nightly runner; the stall report and `settle_diff` (names the node and doc still moving) are worth keeping verbatim |
| seams `wait_for_quiescence`, `hold_hub_events`, `freeze`, inject | test-only control of the hub | drop (D) | drop |

### 5. Gaps: not covered by test2 or by big_hive's current tests, but a full-stack run should

- **Compression / bundling of stored changes**: no test asserts what a fragment bundle contains or that stored size is bounded; `e2e/fragments.rs` only checks hydration. Add a law "bundle plaintext equals `bundle_fragments` of the changes it covers; hydrating from a fragment equals hydrating from its loose commits" over real sync, plus a size measure.
- **Multi-change ingest**: a remote round delivering many commits and fragments at once, out of dependency order, with some opening to garbage (`fragments.rs` has the tier-1 skip/count and later-round dependency cases; nothing over a network, nothing with `n` commits from several authors).
- **A subscriber hearing an unpark hydration**: `renotify` exists (`document/inputs.rs:277`); no test checks that a subscriber attached before the keys arrived hears `Remote` heads when the epoch moves and the doc unparks, nor that a parked doc stays silent.
- **Multi-document plans visible remotely**: all-or-nothing is checked in one database (`e2e/plans.rs`); nothing checks a remote reader never sees half of a plan, or sees the plan after a crash at `Commit` before/after.
- **Crash points at `Commit`** across a whole hive with keyhive state (tier 2 only; test2 only restarts at quiet points).
- **Cursor durability with parked docs across restart** over a real feed (hub e2e covers one hive with fakes).
- **Keyhive rounds racing sync** (the intentional big_sync/keyhive race, AGENTS.md): no test asserts that retries converge and that a rejected pull is retried, only that RV4/TP7 once failed.
- **Backpressure**: bounded mailboxes under a storm of remote commits and notices (`Notice` coalescing law 8 exists in the machine, never under load across hives).
- **Many local principals / invite principal second session** (design: option (a)); **read-only open**; **clock jumps** (tier 2 op).
- **Subduction decode failures / replay**: malformed or replayed items from a peer with a key.
- **Concurrent writers on one doc through the coordinator over the network** with plans across docs, to catch the S2PL queue ordering across hives.
- **Larger fan-out** (`big_node/e2e/many_nodes.rs` is boot/stop only).
- **wasm hives**: nothing runs a hive for `wasm32-unknown-unknown` in an e2e.
- Test hygiene to fix while porting: ED14 is shallow (never creates twice); tier2 AM11 comment records a known invalid-root-proof hazard with concurrent doc-as-member chains, so keep it as a G constraint and an open issue; `restart.rs` and `convergence.rs` duplicate each other's reconnect shapes (RS1 and CN2/LD4): collapse in the generator.

### Open questions for the operator
1. Ephemeral topics (EP1): does the facade keep them?
2. Patches/path filters on notifications (NT2): does anything above big_hive need them?
3. AUTH (author filtering at read time) decides whether L12 and CP8/CP10/CP13 can be asserted at all; schedule it before those ports.
4. History-inclusive access: with checkpoint-on-grant removed, where does a joiner's pre-join history come from (CG6/CG11/EN3)? Confirm the mechanism so L13 is specified against it, not against big_repo's blobs.
