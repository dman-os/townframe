# Automata stack: PR plan (lead, 2026-11-30)

Status: proposal; the operator approved consolidating into about 20 PRs (2026-11-30), and the boundaries are the lead's.
Owner: the automata lane (lead).
Updated: 2026-12-01
Scope: how the automata stack is delivered as GitHub PRs.

Operator's rules:
- One linear gh stack (#166), drafts only, and only the tip is ever made green.
- No work spent making intermediate PRs clean.
- Consolidation is smart: each PR is a meaningful, self-contained chunk, about 20 PRs after #450.

Mechanics:
- A PR's head is the **last** existing branch of its group.
- The groups below are consecutive branch tips in stack order, so nothing is reordered.
- The intermediate branch names stay local and are not added to the stack.
- Line counts exclude `*.graph.json` and lockfiles.

Order of events:
1. Node stack 408 merges first (operator, 2026-11-30: it's less destructive; the only real conflict is the XRPC service layer).
2. The running lanes land.
3. One `git rebase --update-refs` of the whole stack onto main.
4. #205 (service stack) moves to the bottom.
5. Review-thread fixes are folded in during that rebase.
6. `gh stack submit` as drafts.

## PRs 1–34: existing (#164 … #450), unchanged except #205 moving to the bottom

## New PRs after #450 (`stack/automata-33-hive-hub`)

| # | Branches (in order) | Lines | Topic |
|---|---|---|---|
| 35 | 35, 36 | 9.1k | Document and keyhive drivers |
| 36 | 37, 38 | 3.1k | Hub driver; keyhive boundary cleanup |
| 37 | 39, 40, 46, 47 | 4.5k | Sync under the Keyline policy; boundary Quint model |
| 38 | 41, 42, 43, 44, 48, 49 | 3.2k | Hardening: session cap, tombstone walk cost, strict cipher, generative e2e, catalog, keyhive hint |
| 39 | 50, 51 | 2.7k | Ephemeral topics; OPFS persistence |
| 40 | 52, 54, 55 | 3.1k | Write API and facade |
| 41 | 53, 60 | 6.1k | Founding; browser hive |
| 42 | 57, 56, 58, 59 | 6.1k | Content path: local fragments, bursts, two-hive content, actors |
| 43 | 61, 62, 63, 64, 66 | 4.9k | test2 parity batch 1, open vs serve, key durability, writer-only pruning |
| 44 | 45, 67, 69 | 5.4k | Document Quint, test2 batch 2, relay is a node |
| 45 | 71, 73, 68, 75 | 4.4k | ADRs 060–070, frontier scope, writer ingest, docs pass |
| 46 | 76, 74, 79 | 4.6k | Covering re-check, no held wants, write-path equivalence |
| 47 | 78 | 2.9k | Sealed ephemeral |
| 48 | 72 | 8.3k | Multi-individual hives |
| 49 | 86, 86b, 85 | 7.9k | Real-keyhive tests, learned keys, sync waiters |
| 50 | 88, 89, 84 | 5.9k | test2 parity, lock removal and scopes, causal decrypt and checkpoint |
| 51 | 91/98, 95, 96 | 3.0k | Watermark, checkpoint machine, cold hydration |
| 52 | 106 | 3.1k | Stress harness, `big_hive_iroh`, ADR refresh |
| 53 | 107, 103 | 5.7k | Founding with content, interest, browser full stack, access feed |
| 54 | 104 | 2.6k | Simulation step 1 |
| 55 | 111, 110, 112 | 6.7k | Walker kit, pluggable access policy, design docs |
| 56 | 113, 114, 115, 116, 117, 118 | 8.0k | Declared parts, local trees, group-part worker, StaleWrite retry, object routes, facade finish |
| 57 | 120, 122, 119, 123, 121 | 6.6k | Re-grant audit, replaced sessions, frontier epoch, re-grant citations, part generations |
| 58 | 126, 124, 125 | 2.8k | Plain `Send`, cost census, simulation step 2 slice 1 |
| 59+ | 127, 128, 129, 130, 125b | n/a | Today's lanes; grouped when they land |
