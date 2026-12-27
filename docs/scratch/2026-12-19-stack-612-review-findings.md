# Stack 612 review findings and review coverage — the big cabinet / keyline / webnode landing

Status: landed.
Updated: 2026-12-20 with the final #538 review. §§0–10 otherwise describe the pre-landing snapshot, not today's queue. See §12 for the landing and the [marshal ledger](pr-marshal-ledger.md) for dispositions.
Owner: nodules lane (PR marshal).
Date: 2026-12-19.
Scope: every review record on the 85 pull requests of native stack 612, the review records that sit on closed PRs outside it, and whether everything about to land has been reviewed.

## 0. Which stack this is

- The live stack is **612**: 85 PRs, base `main`, created 2026-12-18T16:24:44Z. Stack **166** no longer exists: 49 PRs left it (`RemovedFromStackEvent{stackNumber:166}`) and the same PRs joined 612 at 2026-12-18T16:24:47Z.
- There is no stack 622. `GET /repos/dman-os/townframe/stacks` (needs `Accept: application/vnd.github.nebula-preview+json`), `GET /stacks/622` and GraphQL `pullRequest.stack` all put the newest stack at 612. The "166 → 622" in the handover is "166 → 612".
- Bottom: `#164 stack/automata-01-hygiene` (base `main`). Tip: `#538 stack/node-150-drawer-invites`, the only PR that is not a draft; CI is green on `7a1309d0b` (checks, bench and title check all pass).
- The landing carries 1,204 commits over `main` (857 on the first-parent chain, 85 merge commits).

## 1. Verdict

1. **84 of 85 PRs have a direct `lgtm` from dman-os.** #359 has the closed mirror #540 on its original head `8a21e2a5` (2026-12-10); #541 records the peer work formerly on #341. Recounted all 85 via GraphQL on 2026-12-20.
2. **#538 has an LGTM on `7a1309d0b`**, submitted at 20:38:21 UTC on 2026-12-19, after the original catalog snapshot and before the final merge. That covers the 33 tip commits. This is not a new approval of the restack: `git diff --name-only 7a1309d0b 6a2266820` shows only `.github/workflows/checks.yml` (§12).
3. **17 of those layers (#164–#331) carry a per-PR lgtm that no longer matches the PR.** Those lgtms are from 2026-11-27…11-30. On 2026-12-02 the automata lane rebased the whole chain and moved layer boundaries; #205's service stack, for example, now sits inside #164's layer. Their current commits first appear in the tree lgtm'd on **#430** (2026-12-08), so they are covered, but nobody has re-read those 17 PR diffs since the move.
4. **54 unresolved review threads on 29 PRs** in the stack (48 originally cataloged, six on #538), plus one each on #541 and #522 and six on the dead-end #341. All verbatim below.
5. **The completeness layer the marshal promised does not exist.** Eleven PRs were closed on 2026-12-18 with the same sentence: "its commits are NOT all in the stack's history; the missing work is tracked for a completeness layer before stack 166 lands" (#364, #451, #452, #453, #456, #459, #460, #477, #480, #481, #488). Stack 612 has no such layer. About 140 commits on those branches are absent from the landing by commit subject; the bulk is #364 (the micros nodule, the core cartridge, ADRs 052/053 as they stood on node-98) and #459 (the `src/drawer_scenarios` crate). This is the one thing that needs a decision before the merge.
6. **The re-cut holds up where it claims redundancy.** #341's work was rebuilt inside #359 and reviewed on the mirrors, #522's 67 commits land, and #462, #466, #467, #470, #473, #475, #478, #482, #483, #485, #487, #524, #526, #528, #529, #530, #531, #540 and #541 have nothing of their own outside the landing.

## 2. LGTM coverage per layer

"First lgtm'd tree" is the earliest `lgtm` (by date) whose reviewed head has the layer's commits in its history, with the number of the layer's commits it accounts for. `#522` is the closed `stack/automata-167-facade-port-asks` PR the marshal cut out of the chain on 2026-12-18; its lgtm is the record for the commits that moved into the layers below it.

| # | PR | branch | draft | own lgtm (UTC) | on current head? | first lgtm'd tree holding its commits | open threads |
|---|---|---|---|---|---|---|---|
| 1 | #164 | `stack/automata-01-hygiene` | draft | 2026-11-27T17:18:18Z (old head) | no | #430(4) | 0 |
| 2 | #165 | `stack/automata-02-big-automata` | draft | 2026-11-27T22:10:44Z (old head);2026-11-28T03:37:25Z (old head) | no | #430(1) | 0 |
| 3 | #167 | `stack/automata-03-formal-tools` | draft | 2026-11-28T03:41:35Z (old head) | no | #430(4) | 0 |
| 4 | #186 | `stack/automata-04-ports` | draft | 2026-11-28T16:18:34Z (old head) | no | #430(1) | 0 |
| 5 | #187 | `stack/automata-05-scheduler` | draft | 2026-11-28T17:55:53Z (old head) | no | #430(1) | 0 |
| 6 | #188 | `stack/automata-06-rev-okv` | draft | 2026-11-29T23:09:05Z (old head) | no | #430(3) | 1 |
| 7 | #200 | `stack/automata-07-part-store` | draft | 2026-11-29T23:46:08Z (old head) | no | #430(2) | 1 |
| 8 | #201 | `stack/automata-08-future-form` | draft | 2026-11-29T23:52:11Z (old head) | no | #430(3) | 1 |
| 9 | #202 | `stack/automata-09-bucket-harness` | draft | 2026-11-30T00:12:52Z (old head) | no | #430(7) | 0 |
| 10 | #204 | `stack/automata-10-replay-protocol` | draft | 2026-11-30T00:22:59Z (old head) | no | #430(10) | 1 |
| 11 | #205 | `stack/automata-11-service-stack` | draft | 2026-11-30T02:38:29Z (old head) | no | #430(4) | 2 |
| 12 | #215 | `stack/automata-12-replay-responder` | draft | 2026-11-30T02:55:12Z (old head) | no | #430(14) | 5 |
| 13 | #291 | `stack/automata-13-object-jobs` | draft | 2026-11-30T02:58:32Z (old head) | no | #430(5) | 0 |
| 14 | #331 | `stack/automata-14-bucket-walk` | draft | 2026-11-30T03:01:02Z (old head) | no | #430(1) | 0 |
| 15 | #328 | `stack/automata-15-cursor-trims` | draft | 2026-11-30T03:02:17Z (old head) | no | #430(2) | 0 |
| 16 | #330 | `stack/automata-16-incremental-routes` | draft | 2026-11-30T03:05:18Z (old head) | no | #430(3) | 0 |
| 17 | #329 | `stack/automata-17-part-lifecycle` | draft | 2026-11-30T03:06:50Z (old head) | no | #430(5) | 0 |
| 18 | #359 | `stack/automata-19-sqlite` | draft | **none** | no | #430(182) | 0 |
| 19 | #430 | `stack/automata-20-keyline-sqlite` | draft | 2026-12-08T09:33:28Z  | yes | #430(4) | 0 |
| 20 | #434 | `stack/automata-21-membership` | draft | 2026-12-08T10:13:57Z  | yes | #434(3) | 0 |
| 21 | #437 | `stack/automata-22-sql-shared` | draft | 2026-12-10T08:56:59Z  | yes | #437(2) | 0 |
| 22 | #439 | `stack/automata-23-big-hive` | draft | 2026-12-10T09:01:52Z  | yes | #439(18) | 0 |
| 23 | #440 | `stack/automata-24-hive-sedimentree` | draft | 2026-12-10T10:07:14Z  | yes | #440(2) | 1 |
| 24 | #441 | `stack/automata-26-kit-driver` | draft | 2026-12-10T10:36:55Z  | yes | #441(2) | 0 |
| 25 | #442 | `stack/automata-25-keyline-eval` | draft | 2026-12-10T13:23:25Z  | yes | #442(25) | 1 |
| 26 | #443 | `stack/automata-28-keyhive-sqlite` | draft | 2026-12-10T13:35:00Z  | yes | #443(6) | 0 |
| 27 | #444 | `stack/automata-27-hive-document` | draft | 2026-12-10T13:44:06Z  | yes | #444(6) | 1 |
| 28 | #445 | `stack/automata-29-hive-sessions` | draft | 2026-12-10T13:48:07Z  | yes | #445(3) | 0 |
| 29 | #446 | `stack/automata-30-hive-writes` | draft | 2026-12-10T13:53:31Z  | yes | #446(4) | 0 |
| 30 | #447 | `stack/automata-31-hive-keyhive` | draft | 2026-12-11T00:47:06Z  | yes | #447(4) | 0 |
| 31 | #448 | `stack/automata-34-sqlite-exec` | draft | 2026-12-11T00:57:51Z  | yes | #448(2) | 1 |
| 32 | #449 | `stack/automata-32-hive-executor` | draft | 2026-12-11T01:05:11Z  | yes | #449(4) | 0 |
| 33 | #450 | `stack/automata-33-hive-hub` | draft | 2026-12-11T01:12:54Z  | yes | #450(1) | 0 |
| 34 | #489 | `stack/automata-36-hive-keyhive-driver` | draft | 2026-12-15T20:40:54Z  | yes | #489(17) | 7 |
| 35 | #490 | `stack/automata-38-keyhive-cleanup` | draft | 2026-12-15T20:50:42Z  | yes | #490(13) | 0 |
| 36 | #491 | `stack/automata-47-keyhive-readability` | draft | 2026-12-15T21:26:21Z  | yes | #491(16) | 0 |
| 37 | #492 | `stack/automata-49-keyhive-notify` | draft | 2026-12-15T21:35:25Z  | yes | #492(18) | 0 |
| 38 | #493 | `stack/automata-51-hive-web` | draft | 2026-12-15T21:43:35Z  | yes | #493(8) | 2 |
| 39 | #494 | `stack/automata-55-tip-triage` | draft | 2026-12-15T22:06:30Z  | yes | #494(15) | 5 |
| 40 | #495 | `stack/automata-60-hive-browser` | draft | 2026-12-15T22:27:43Z  | yes | #495(9) | 0 |
| 41 | #496 | `stack/automata-59-actor-write-api` | draft | 2026-12-15T22:45:22Z  | yes | #496(11) | 2 |
| 42 | #497 | `stack/automata-66-writer-pruning` | draft | 2026-12-15T22:52:35Z  | yes | #497(8) | 0 |
| 43 | #498 | `stack/automata-69-relay-is-a-node` | draft | 2026-12-15T22:56:47Z  | yes | #498(6) | 0 |
| 44 | #499 | `stack/automata-75-docs-pass` | draft | 2026-12-16T00:11:13Z  | yes | #499(21) | 0 |
| 45 | #500 | `stack/automata-79-write-path-equiv` | draft | 2026-12-16T00:22:30Z  | yes | #500(10) | 0 |
| 46 | #501 | `stack/automata-78-hive-ephemeral` | draft | 2026-12-16T00:31:34Z  | yes | #501(8) | 0 |
| 47 | #502 | `stack/automata-72-multi-identity` | draft | 2026-12-16T11:00:46Z  | yes | #502(28) | 1 |
| 48 | #503 | `stack/automata-85-sync-waiters` | draft | 2026-12-16T11:17:12Z  | yes | #503(23) | 0 |
| 49 | #504 | `stack/automata-84-causal-decrypt` | draft | 2026-12-16T11:48:57Z  | yes | #504(14) | 1 |
| 50 | #505 | `stack/automata-96-cold-hydration` | draft | 2026-12-16T12:39:46Z  | yes | #505(8) | 1 |
| 51 | #506 | `stack/automata-106-landed-1129` | draft | 2026-12-16T12:42:39Z  | yes | #506(23) | 0 |
| 52 | #507 | `stack/automata-103-access-feed` | draft | 2026-12-16T12:55:14Z  | yes | #507(14) | 0 |
| 53 | #508 | `stack/automata-104-sim-step1` | draft | 2026-12-16T13:02:08Z  | yes | #508(6) | 0 |
| 54 | #509 | `stack/automata-112-design-docs` | draft | 2026-12-16T13:16:26Z  | yes | #509(12) | 1 |
| 55 | #510 | `stack/automata-118-facade-finish` | draft | 2026-12-16T20:56:42Z  | yes | #510(16) | 1 |
| 56 | #511 | `stack/automata-121-part-drop` | draft | 2026-12-16T21:36:53Z  | yes | #511(15) | 0 |
| 57 | #512 | `stack/automata-124-cost-census` | draft | 2026-12-16T21:38:05Z  | yes | #512(7) | 0 |
| 58 | #513 | `stack/automata-129-sync-chatter` | draft | 2026-12-16T21:43:06Z  | yes | #513(33) | 0 |
| 59 | #514 | `stack/automata-132b-browser-fixes` | draft | 2026-12-16T21:46:03Z  | yes | #514(10) | 0 |
| 60 | #515 | `stack/automata-143b-listing-law` | draft | 2026-12-16T21:54:58Z  | yes | #515(23) | 0 |
| 61 | #516 | `stack/automata-145-reconcile` | draft | 2026-12-16T21:55:53Z  | yes | #516(11) | 0 |
| 62 | #517 | `stack/automata-155-facade-revision` | draft | 2026-12-17T00:14:40Z  | yes | #517(23) | 1 |
| 63 | #518 | `stack/automata-149-audit-f4-f5-f7` | draft | 2026-12-17T00:43:41Z  | yes | #518(7) | 0 |
| 64 | #519 | `stack/automata-159-closure-filter` | draft | 2026-12-17T00:49:36Z  | yes | #519(20) | 0 |
| 65 | #520 | `stack/automata-151b-c44-linear` | draft | 2026-12-17T00:57:08Z  | yes | #520(16) | 0 |
| 66 | #521 | `stack/automata-168-reconcile` | draft | 2026-12-17T01:17:16Z  | yes | #521(18) | 0 |
| 67 | #464 | `stack/node-115a-automerge-012` | draft | 2026-12-18T17:39:41Z  | yes | #522(12), #465(4) | 0 |
| 68 | #465 | `stack/node-115-cabinet-docs` | draft | 2026-12-17T11:58:07Z  | yes | #465(12) | 1 |
| 69 | #471 | `stack/node-123-drawer-types` | draft | 2026-12-17T11:59:32Z  | yes | #471(2) | 0 |
| 70 | #472 | `stack/node-124-drawer-membership` | draft | 2026-12-17T12:00:26Z  | yes | #472(1) | 0 |
| 71 | #474 | `stack/node-127-drawer-listing` | draft | 2026-12-17T12:09:50Z  | yes | #474(7) | 0 |
| 72 | #476 | `stack/node-129-node-on-hive` | draft | 2026-12-17T12:50:25Z  | yes | #522(4), #476(44) | 3 |
| 73 | #484 | `stack/node-138-realm-proxies` | draft | 2026-12-17T20:02:14Z  | yes | #522(10), #484(48) | 1 |
| 74 | #606 | `stack/node-145a-doc-founding` | draft | 2026-12-18T18:42:37Z  | yes | #533(4) | 0 |
| 75 | #607 | `stack/node-145b-cabinet-wasm` | draft | 2026-12-18T21:02:46Z  | yes | #522(26), #533(2) | 0 |
| 76 | #608 | `stack/node-145c-facade-port-asks` | draft | 2026-12-18T21:18:39Z  | yes | #522(3), #533(4) | 1 |
| 77 | #609 | `stack/node-145d-realm-groundwork` | draft | 2026-12-18T21:44:27Z  | yes | #533(37) | 1 |
| 78 | #610 | `stack/node-145e-webnode-wasm` | draft | 2026-12-18T23:02:54Z  | yes | #533(45) | 1 |
| 79 | #611 | `stack/node-145f-nodule-e2e` | draft | 2026-12-18T23:04:39Z  | yes | #533(17) | 0 |
| 80 | #532 | `stack/node-145-converge` | draft | 2026-12-18T23:19:51Z  | yes | #533(7), #522(10) | 2 |
| 81 | #533 | `stack/node-146-blobs-in-hive-store` | draft | 2026-12-17T21:02:46Z  | yes | #533(8) | 0 |
| 82 | #534 | `stack/node-147-blob-transfer-stall` | draft | 2026-12-17T21:04:54Z  | yes | #534(13) | 0 |
| 83 | #536 | `stack/node-148-webnode-executor` | draft | 2026-12-19T00:12:54Z  | yes | #522(2), #536(25) | 1 |
| 84 | #537 | `stack/node-149-relay-peers` | draft | 2026-12-19T00:13:55Z  | yes | #537(1) | 0 |
| 85 | #538 | `stack/node-150-drawer-invites` | ready | 2026-12-19T20:38:21Z | yes on 7a1309d0b, before restack | #538(33) | 6 |

## 3. Every review comment, PR by PR

Reviews are the GitHub review records (`COMMENTED` with a body), threads are inline comments (`unresolved` where GitHub still marks them so). Bot comments (coderabbit, codecov) are left out.

### #164 · stack position 1 · `stack/automata-01-hygiene`

**chore: repo hygiene + production-readiness ledger**

Reviews:
- **dman-os** `COMMENTED` 2026-11-27T17:18:18Z
  > lgtm

### #165 · stack position 2 · `stack/automata-02-big-automata`

**refactor: big_automata (rebased onto main, WIP)**

Reviews:
- **dman-os** `COMMENTED` 2026-11-27T22:10:44Z
  > lgtm
- **dman-os** `COMMENTED` 2026-11-28T03:37:25Z
  > lgtm but only because I wrote it, didn't read

### #167 · stack position 3 · `stack/automata-03-formal-tools`

**build(nix): quint + Apalache 0.62.4 and the quint-connect pin (from #117)**

Reviews:
- **dman-os** `COMMENTED` 2026-11-28T03:41:35Z
  > lgtm

### #186 · stack position 4 · `stack/automata-04-ports`

**refactor(big_automata): cursor, watermark and bucket ports + ids/outbox/multibase fixes**

Reviews:
- **dman-os** `COMMENTED` 2026-11-28T16:18:34Z
  > lgtm

### #187 · stack position 5 · `stack/automata-05-scheduler`

**feat(big_automata): sans-io Scheduler and KeyedScheduler**

Reviews:
- **dman-os** `COMMENTED` 2026-11-28T17:55:53Z
  > lgtm

### #188 · stack position 6 · `stack/automata-06-rev-okv`

**feat(big_automata): rev stream read contract and okv (memory)**

Reviews:
- **dman-os** `COMMENTED` 2026-11-29T23:09:05Z
  > lgtm
Threads:
- `src/big_automata/okv/laws.rs:13`
  **dman-os** 2026-11-29T22:57:50Z
  > i wonder if we'd underspecified this. is there a hard limit on a page? there should be, what if there are a million items under a rev. what can we do about that? either we must limit the size of a single rev or maybe we can have an in-rev ordering approach and then use `limit`/`cursors` within a single rev? how does the current impl degrade?
  **dman-os** 2026-11-29T22:58:45Z
  > i'm also interested in how our testing didn't catch this, doesn't proptest have "boundary" probing? what kind of testing could have caught this?
  **dman-os** 2026-11-29T22:59:10Z
  > i suppose even boundary probing would have issues as long as it didn't choose a number that crashed/OOMed the program

### #200 · stack position 7 · `stack/automata-07-part-store`

**feat(big_automata): memory part store**

Reviews:
- **dman-os** `COMMENTED` 2026-11-29T23:46:08Z
  > lgtm
Threads:
- `src/big_automata/part_store/laws.rs:12`
  **dman-os** 2026-11-29T23:14:10Z
  > "reconstructs acccess" has been removed in the latest code, yes?

### #201 · stack position 8 · `stack/automata-08-future-form`

**feat(big_automata): FutureForm traits, wasm32 build, blake3 digest**

Reviews:
- **dman-os** `COMMENTED` 2026-11-29T23:52:11Z
  > lgtm
Threads:
- `src/big_automata/part_store/laws.rs:1`
  **dman-os** 2026-11-29T23:49:33Z
  > hmm, how much work would it be to make payloads opaque bytes? does anyone but the sync backend look at them? Keys are opaque, non-utf8 bytes yes?

### #202 · stack position 9 · `stack/automata-09-bucket-harness`

**feat(big_automata): authorized reads and bucket sync harness**

Reviews:
- **dman-os** `COMMENTED` 2026-11-30T00:12:52Z
  > lgtm

### #204 · stack position 10 · `stack/automata-10-replay-protocol`

**feat(big_automata): replay session protocol (laws, machines, Quint model)**

Reviews:
- **dman-os** `COMMENTED` 2026-11-30T00:22:59Z
  > lgtm
Threads:
- `src/big_automata/replay/client.rs:167`
  **dman-os** 2026-11-30T00:21:34Z
  > a subscription can have a lot of routes, having set based methods instead of incremental mutators might be too inefficent. generally, evaluate any other pieces in the replay protocol that assume 5-12 routes that change infriquently where realistically, we can expect hundreds (due to interest driven live object routes), a set that change everytime an interest opens an object lane 

### #205 · stack position 11 · `stack/automata-11-service-stack`

**feat(service): drop-as-cancel, typed endpoint identity, wasm iroh client**

Reviews:
- **dman-os** `COMMENTED` 2026-11-30T00:24:45Z
  > consider moving this PR under the others since it doesn't depend on the rest of the stack and can be merged immediately (so that other lanes that work on top of this can rebase)
- **dman-os** `COMMENTED` 2026-11-30T02:38:29Z
  > lgtm
Threads:
- `src/service_client_iroh_rs/lib.rs:16` (outdated on the current head)
  **dman-os** 2026-11-30T00:42:05Z
  > this is a problem. doesn't xrpc have subscriptions?? how do we enable full XRPC support. Also, this is XRPC over iroh-http
- `src/service_client_native_rs/transport.rs:1` (outdated on the current head)
  **dman-os** 2026-11-30T02:37:57Z
  > i thought we decided to replace IRPC with our own postcard based scheme? is this in the ledger?

### #215 · stack position 12 · `stack/automata-12-replay-responder`

**feat(big_automata): replay responder over the part store**

Reviews:
- **dman-os** `COMMENTED` 2026-11-30T02:55:12Z
  > lgtm
Threads:
- `src/big_automata_iroh/lib.rs:14`
  **dman-os** 2026-11-30T02:46:05Z
  > let's consider replacing all mutexes in big hive and below with surelock
- `src/big_automata/replay/spec/server.md:1`
  **dman-os** 2026-11-30T02:47:32Z
  > is this based on quint rust connect? why wouldn't the quint machine drive rust directly?? 
- `src/big_automata/replay/wire.rs:127`
  **dman-os** 2026-11-30T02:50:26Z
  > i thought we discussed removing the stringly stuff from service_core_rs. look in the transcript of our discussions around improving service utils rs, looks like you neglected a lot of decisions we made there
- `src/big_automata_iroh/Cargo.toml:1`
  **dman-os** 2026-11-30T02:51:55Z
  > hmm, this crate might be misnamed since it doesn't just hold the iroh binding but the service protocol itself.
- `src/big_automata/part_store.rs:252` (outdated on the current head)
  **dman-os** 2026-11-30T02:54:29Z
  > do we have byte budget limits on replay page reads?

### #291 · stack position 13 · `stack/automata-13-object-jobs`

**feat(big_automata): ObjectJobs, one peer's per-object backend work**

Reviews:
- **dman-os** `COMMENTED` 2026-11-30T02:58:32Z
  > lgtm

### #331 · stack position 14 · `stack/automata-14-bucket-walk`

**refactor(big_automata): the bucket machine walks only; a pull budget replaces job tracking**

Reviews:
- **dman-os** `COMMENTED` 2026-11-30T03:01:02Z
  > lgtm

### #328 · stack position 15 · `stack/automata-15-cursor-trims`

**refactor(big_automata): cursor machine tracks part cursors only**

Reviews:
- **dman-os** `COMMENTED` 2026-11-30T03:02:17Z
  > lgtm

### #330 · stack position 16 · `stack/automata-16-incremental-routes`

**refactor(big_automata): incremental route APIs, no set diffs**

Reviews:
- **dman-os** `COMMENTED` 2026-11-30T03:05:18Z
  > lgtm

### #329 · stack position 17 · `stack/automata-17-part-lifecycle`

**feat(big_automata): PartLifecycle machine**

Reviews:
- **dman-os** `COMMENTED` 2026-11-30T03:06:50Z
  > lgtm

### #430 · stack position 19 · `stack/automata-20-keyline-sqlite`

**feat(keyline_sqlite): a SQL-backed Keyline sharing the caller's transaction**

Reviews:
- **dman-os** `COMMENTED` 2026-12-08T09:33:28Z
  > lgtm

### #434 · stack position 20 · `stack/automata-21-membership`

**fix(big_automata): a peer never changes membership; notifications for non-members are parked**

Reviews:
- **dman-os** `COMMENTED` 2026-12-08T10:13:57Z
  > lgtm

### #437 · stack position 21 · `stack/automata-22-sql-shared`

**refactor(sqlite_rs): one database-handle trait for every store; keyline_sqlite bench workloads shared**

Reviews:
- **dman-os** `COMMENTED` 2026-12-10T08:56:59Z
  > lgtm

### #439 · stack position 22 · `stack/automata-23-big-hive`

**feat(big_hive): design docs and crate skeleton**

Reviews:
- **dman-os** `COMMENTED` 2026-12-10T09:01:52Z
  > lgtm

### #440 · stack position 23 · `stack/automata-24-hive-sedimentree`

**feat(big_hive): sedimentree storage in SQLite**

Reviews:
- **dman-os** `COMMENTED` 2026-12-10T10:07:14Z
  > lgtm
Threads:
- `src/big_hive/sedimentree/tree.rs:1`
  **dman-os** 2026-12-10T09:13:03Z
  > is the lru module from utils_rs relevant here?

### #441 · stack position 24 · `stack/automata-26-kit-driver`

**feat(big_automata): shared driver skeleton and kit Clock**

Reviews:
- **dman-os** `COMMENTED` 2026-12-10T10:36:55Z
  > lgtm

### #442 · stack position 25 · `stack/automata-25-keyline-eval`

**feat(keyline_sqlite): materialized Keyline evaluation**

Reviews:
- **dman-os** `COMMENTED` 2026-12-10T13:23:25Z
  > lgtm
Threads:
- `src/keyline_sqlite/sqlite/migrations/002_materialized_evaluation.sql:18`
  **dman-os** 2026-12-10T13:04:35Z
  > huh, staging table that's set and cleared in a txn? what are the ramifications of this? 

### #443 · stack position 26 · `stack/automata-28-keyhive-sqlite`

**feat(keyhive_sqlite): the SQLite KeyhiveStore**

Reviews:
- **dman-os** `COMMENTED` 2026-12-10T13:35:00Z
  > lgtm

### #444 · stack position 27 · `stack/automata-27-hive-document`

**feat(big_hive): the Document machine**

Reviews:
- **dman-os** `COMMENTED` 2026-12-10T13:44:06Z
  > lgtm
- **dman-os** `COMMENTED` 2026-12-10T14:02:43Z
  > big red
Threads:
- `src/big_hive/document.rs:257`
  **dman-os** 2026-12-10T13:56:37Z
  > uhh, so looking at this and Work and Edit and all the other types, the way the big hive is written doesn't make it clear as to what runs inside of it's event loop and what runs on the client's thread. 
  **dman-os** 2026-12-10T14:02:28Z
  > it's as I feared, all the closure based APIs on the facade require Send! this can't stand and is a major regression compared to big_repo

### #445 · stack position 28 · `stack/automata-29-hive-sessions`

**feat(big_automata): Interest and Sessions machines**

Reviews:
- **dman-os** `COMMENTED` 2026-12-10T13:48:07Z
  > lgtm

### #446 · stack position 29 · `stack/automata-30-hive-writes`

**feat(big_hive): the Write coordinator**

Reviews:
- **dman-os** `COMMENTED` 2026-12-10T13:53:31Z
  > lgtm

### #447 · stack position 30 · `stack/automata-31-hive-keyhive`

**feat(big_hive): the Keyhive boundary machine**

Reviews:
- **dman-os** `COMMENTED` 2026-12-11T00:47:06Z
  > lgtm

### #448 · stack position 31 · `stack/automata-34-sqlite-exec`

**feat(sqlite_rs): Pool and Inline executors, typed Busy, WIT read transaction**

Reviews:
- **dman-os** `COMMENTED` 2026-12-11T00:57:51Z
  > lgtm
Threads:
- `src/sqlite_rs/handle.rs:68`
  **dman-os** 2026-12-11T00:53:50Z
  > more Send boxed closures! this is bad rust API design and painful to use. We're not using typescript here

### #449 · stack position 32 · `stack/automata-32-hive-executor`

**feat(big_hive): commit-plan executor with key-epoch validation**

Reviews:
- **dman-os** `COMMENTED` 2026-12-11T01:05:11Z
  > lgtm

### #450 · stack position 33 · `stack/automata-33-hive-hub`

**feat(big_hive): the Hub machine**

Reviews:
- **dman-os** `COMMENTED` 2026-12-11T01:12:54Z
  > lgtm

### #489 · stack position 34 · `stack/automata-36-hive-keyhive-driver`

**feat(big_hive): the Document and keyhive drivers**

Reviews:
- **dman-os** `COMMENTED` 2026-12-15T20:40:54Z
  > lgtm
Threads:
- `src/big_hive/document.rs:1`
  **dman-os** 2026-12-15T19:07:38Z
  > these kind of files could use strucstrike cleanup. like, i'm not easily able to figure out which struct contains which when there's like 20 of them
- `src/big_hive/document/driver.rs:1`
  **dman-os** 2026-12-15T19:25:29Z
  > previous PRs make better sense in the context of the drivers but I think we can do better for this sans io format to shine better light to the meat of the logic. a lot of the real business logic is hidden down below. I guess we should develop a theory of how we cean improve readability because there's the ceremony, the boilerplate of making them sans-io and there's the actual logic they do and it's hard to tell that apart rn
  > 
  **dman-os** 2026-12-15T19:33:08Z
  > an easy one is that public things should always be higher in the file. I mean, it's going to be hard to improve the DocumentMachine because it fits well the sans io great but...it's also scattered the logic across a million micro methods which is...mainly because the sans-io. No clue how we can improve this or...idk...how can we adopt such code to be written in a normal procederal style. Maybe using async + trap based effects (from the old big_sync/traps.rs). Part of the issue is we have this monolothic blocks of verbs. Methods should be grouped by impl blocks and have adjectives/adverbs for related families. Also, maybe we can look into tools that make it easy to look at call/symbol graphs? I always thought they were silly but now I'm seeing that that's mainly because I expected to spend a lot of time understanding code instead of quickly reviewing it
- `src/big_hive/document/inputs.rs:164`
  **dman-os** 2026-12-15T19:42:16Z
  > this is just correctness right? the facade doesn't really expose "your read was cancelled" because the mutex would protect against that?
- `src/big_hive/e2e/fragments.rs:125`
  **dman-os** 2026-12-15T20:23:19Z
  > hmm, how come this code is e2e only and not in prod?
  > 
- `src/big_hive/keyhive_driver/codec.rs:1`
  **dman-os** 2026-12-15T20:29:08Z
  > explain the rationale for this module
- `src/big_hive/executor.rs:1`
  **dman-os** 2026-12-15T20:37:04Z
  > yeah so i'm sorta drowning in the number of abstractions. executor, pump, driver, backend, coodinator. This crate needs a README.md to make sense of it
- `src/big_hive/cipher.rs:1`
  **dman-os** 2026-12-15T20:39:49Z
  > also, this crate suffers from too much module flatness. for example, modules used by only a single module conceputally or physcially should be submodules.
  > 

### #490 · stack position 35 · `stack/automata-38-keyhive-cleanup`

**feat(big_hive): the Hub driver; keyhive boundary cleanup**

Reviews:
- **dman-os** `COMMENTED` 2026-12-15T20:50:42Z
  > lgtm

### #491 · stack position 36 · `stack/automata-47-keyhive-readability`

**feat(big_hive): sync under the Keyline policy; boundary Quint model**

Reviews:
- **dman-os** `COMMENTED` 2026-12-15T21:26:21Z
  > lgtm

### #492 · stack position 37 · `stack/automata-49-keyhive-notify`

**fix(big_hive): hardening: session cap, tombstone walk cost, strict cipher, generative e2e, catalog, keyhive hint**

Reviews:
- **dman-os** `COMMENTED` 2026-12-15T21:35:25Z
  > lgtm

### #493 · stack position 38 · `stack/automata-51-hive-web`

**feat(big_hive): ephemeral topics; OPFS persistence**

Reviews:
- **dman-os** `COMMENTED` 2026-12-15T21:43:35Z
  > lgtm
Threads:
- `src/sqlite_rs/lib.rs:1`
  **dman-os** 2026-12-15T21:40:15Z
  > how well do these feature flags work? do they complicate our matrix CI job? would a sqlite_web_rs/sqlite_native_rs backends improve that
- `src/big_hive_web/main.rs:1`
  **dman-os** 2026-12-15T21:42:47Z
  > do any of xxx_web crates ship anything? if not, they sound like test fixtures that should be under other crates? in fact...flag any other src/xxx dirs that are fixture like and not actual source.

### #494 · stack position 39 · `stack/automata-55-tip-triage`

**feat(big_hive): the write API and facade**

Reviews:
- **dman-os** `COMMENTED` 2026-12-15T22:06:30Z
  > lgtm
Threads:
- `Cargo.toml:1`
  **dman-os** 2026-12-15T21:47:15Z
  > when we merge this stack, let's adopt
  > 
  > ```
  > [profile.dev]
  > debug = "line-tables-only"
  > 
  > [profile.dev.package."*"]
  > debug = false
  > ```
- `src/big_hive/document/pump.rs:517`
  **dman-os** 2026-12-15T21:58:18Z
  > not good as I've already said
- `src/big_hive/facade.rs:721`
  **dman-os** 2026-12-15T22:01:27Z
  > did the old big_Repo have a static bound on the closure? that'd be limiting. We're not even doing async inside of the closure
- `src/big_hive/facade/directory.rs:1`
  **dman-os** 2026-12-15T22:03:54Z
  > this is nice. we might actually introduce DIDs for documents soon because the PQC sketches for keyhive introduce 2KiB keys for document ids which just won't do in URLs and general references.
- `src/big_hive/facade.rs:1`
  **dman-os** 2026-12-15T22:05:34Z
  > we gotta figure out the story of adding examples.rs for some of our crates.

### #495 · stack position 40 · `stack/automata-60-hive-browser`

**feat(big_hive): founding; the browser hive**

Reviews:
- **dman-os** `COMMENTED` 2026-12-15T22:27:43Z
  > lgtm

### #496 · stack position 41 · `stack/automata-59-actor-write-api`

**feat(big_hive): the content path: local fragments, bursts, two-hive content, actors**

Reviews:
- **dman-os** `COMMENTED` 2026-12-15T22:45:22Z
  > lgtm
Threads:
- `src/big_hive/keyhive_driver.rs:719`
  **dman-os** 2026-12-15T22:38:09Z
  > do we have tooling that makes these kinds of renames easier for agents?
- `src/big_hive/document.rs:1`
  **dman-os** 2026-12-15T22:45:17Z
  > ngl, we probably should introduce the Machine suffix to some of the nouns. That would have made reading big hive so much better. 

### #497 · stack position 42 · `stack/automata-66-writer-pruning`

**test(big_hive): test2 parity batch 1, open vs serve, key durability, writer-only pruning**

Reviews:
- **dman-os** `COMMENTED` 2026-12-15T22:52:35Z
  > lgtm

### #498 · stack position 43 · `stack/automata-69-relay-is-a-node`

**feat(big_hive): Document Quint model, test2 batch 2, a relay is a node**

Reviews:
- **dman-os** `COMMENTED` 2026-12-15T22:56:47Z
  > lgtm

### #499 · stack position 44 · `stack/automata-75-docs-pass`

**docs(big_hive): ADRs 060-070, frontier scope, writer ingest, docs pass**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T00:11:13Z
  > lgtm

### #500 · stack position 45 · `stack/automata-79-write-path-equiv`

**fix(big_hive): covering re-check, no held wants, write-path equivalence**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T00:22:30Z
  > lgtm

### #501 · stack position 46 · `stack/automata-78-hive-ephemeral`

**feat(big_hive): sealed ephemeral messages**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T00:31:34Z
  > lgtm

### #502 · stack position 47 · `stack/automata-72-multi-identity`

**feat(big_hive): multi-individual hives**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T11:00:46Z
  > lgtm
Threads:
- `src/keyline_sqlite/lib.rs:1`
  **dman-os** 2026-12-16T00:45:19Z
  > why the fuck are things moving around? is something wrong with the formatting? or is it because the draft PRs don't have pre-commits? let's fix pre-commit so that doesn't run the clippy and heavy gates but does formatting and other cheap checks

### #503 · stack position 48 · `stack/automata-85-sync-waiters`

**test(big_hive): real-keyhive tests, learned keys, sync waiters**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T11:17:12Z
  > lgtm

### #504 · stack position 49 · `stack/automata-84-causal-decrypt`

**feat(big_hive): test2 parity, lock removal and scopes, causal decrypt and checkpoint**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T11:48:57Z
  > lgtm
Threads:
- `src/big_hive/document.rs:229`
  **dman-os** 2026-12-16T11:46:36Z
  > it does move the sedimentree heads tho

### #505 · stack position 50 · `stack/automata-96-cold-hydration`

**feat(big_hive): watermark, checkpoint machine, cold hydration**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T12:39:46Z
  > lgtm
Threads:
- `src/big_hive/document/inputs.rs:217`
  **dman-os** 2026-12-16T12:01:12Z
  > under what circumstances does this happen? what's a keyhive move? do we have optimistic writes?
  **dman-os** 2026-12-16T12:02:59Z
  > remote revocations coming in? so we heal the doc handles? how well does it work? my expectation was that we'd brick the handle and force re-aquiry? mainly, i'm trying to figure out how this would work from the embedders of big hive...would they have to setup retry loops or fancy exception handling whenever using the handles?

### #506 · stack position 51 · `stack/automata-106-landed-1129`

**feat(big_hive_iroh): stress harness, big_hive_iroh, ADR refresh**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T12:42:39Z
  > lgtm

### #507 · stack position 52 · `stack/automata-103-access-feed`

**feat(big_hive): founding with content, interest, browser full stack, access feed**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T12:55:14Z
  > lgtm

### #508 · stack position 53 · `stack/automata-104-sim-step1`

**feat(big_hive): simulation step 1**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T13:02:08Z
  > lgtm. i'd forgotten this existed, how can we intersect this with the stress test? because the latter has been most useful in uncovering bugs but with the stress setup, we can run the stress in a...way that we can replay what happend. or in other words, what's the fidelity delta between the two that stress turned out being more useufl

### #509 · stack position 54 · `stack/automata-112-design-docs`

**feat(big_hive): walker kit, pluggable access policy, design docs**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T13:16:26Z
  > lgtm. let's figure out how we can improve our backcompat story. maybe we can design a testing system that setups a node on a previously published/trunk node and then does migrations and then runs tests to see if things break. how do software that must keep backcompat make it work? there's multiplpe elements. making sure user code and data works as expected and making sure the migration code for internal stuff doesn't break on edge cases and so forth. what I'm getting at is I think we'll have to setup this story in the foundation/bones of the project to improve our velocity after we actually ship
  > 
Threads:
- `src/big_automata_sqlite/access.rs:133`
  **dman-os** 2026-12-16T13:11:31Z
  > make this a helper in sqlite_utils_rs ?

### #510 · stack position 55 · `stack/automata-118-facade-finish`

**feat(big_hive): declared parts, local trees, group-part worker, StaleWrite retry, object routes, facade finish**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T20:56:42Z
  > lgtm
Threads:
- `src/big_automata/kit/walk/spec/_apalache-out/server/2026-11-29T04-21-19_120446145912116024/run.txt:1`
  **dman-os** 2026-12-16T13:19:33Z
  > what are these files?

### #511 · stack position 56 · `stack/automata-121-part-drop`

**fix(big_hive): re-grant audit, replaced sessions, frontier epoch, re-grant citations, part generations**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T21:36:53Z
  > lgtm

### #512 · stack position 57 · `stack/automata-124-cost-census`

**perf(big_hive): plain Send, cost census, simulation step 2 slice 1**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T21:38:05Z
  > lgtm

### #513 · stack position 58 · `stack/automata-129-sync-chatter`

**fix(big_hive): sync chatter, scheduling and lanes 125-130**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T21:43:06Z
  > lgtm

### #514 · stack position 59 · `stack/automata-132b-browser-fixes`

**fix(big_hive): shutdown order, node-routed services, cabinet asks, reconcile, browser fixes**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T21:46:03Z
  > lgtm

### #515 · stack position 60 · `stack/automata-143b-listing-law`

**feat(big_hive): multi-document writes, multi-individual simulation and fixes, listing law**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T21:54:58Z
  > lgtm

### #516 · stack position 61 · `stack/automata-145-reconcile`

**test(big_hive): simulation: missing middle, restart durability, unknown peer; reconcile**

Reviews:
- **dman-os** `COMMENTED` 2026-12-16T21:55:53Z
  > lgtm

### #517 · stack position 62 · `stack/automata-155-facade-revision`

**refactor(big_hive): no inline SQL, browser grant, refused plans with rows, the facade revision**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T00:14:40Z
  > lgtm
Threads:
- `src/big_hive/facade.rs:2102`
  **dman-os** 2026-12-17T00:10:52Z
  > we're abusing the word `hold` for too many uses. generally, i dislike the trend of short verbs that all the drivers and machines have. let's prefer more CS words/phrases. 
  **dman-os** 2026-12-17T00:13:01Z
  > like, there's `ready` and then there's `wait_bound` even tho both wait for things

### #518 · stack position 63 · `stack/automata-149-audit-f4-f5-f7`

**fix(big_hive): SQL audit, stranger ingest, accept limit, declared chunk 250, audit fixes**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T00:43:41Z
  > lgtm

### #519 · stack position 64 · `stack/automata-159-closure-filter`

**feat(big_hive): local sibling sync, FaultyDb, lock audit, the closure filter**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T00:49:36Z
  > lgtm

### #520 · stack position 65 · `stack/automata-151b-c44-linear`

**feat(big_hive): closure member chains, missing tests, individual cost, keyhive frame lock, hard page caps, named wire structs**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T00:57:08Z
  > lgtm

### #521 · stack position 66 · `stack/automata-168-reconcile`

**feat(big_hive): membership batches in plans, multi-document founding, no inline SQL, reconcile**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T01:17:16Z
  > lgtm

### #464 · stack position 67 · `stack/node-115a-automerge-012`

**build(deps): automerge 0.12 and the autosurgeon fork on 0.12, workspace-wide**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T01:17:46Z
  > this has merge conflicts
- **dman-os** `COMMENTED` 2026-12-18T17:39:41Z
  > lgtm

### #465 · stack position 68 · `stack/node-115-cabinet-docs`

**refactor(big_cabinet): the doc layer on big_hive (WIP)**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T11:58:07Z
  > lgtm
Threads:
- `src/big_cabinet/index/datum_set.rs:258`
  **dman-os** 2026-12-17T11:56:15Z
  > what's the boot loop still for?

### #471 · stack position 69 · `stack/node-123-drawer-types`

**feat(big_cabinet): drawers on Keyline: descriptor types and founding (ADR 073 layers 3-4)**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T11:59:32Z
  > lgtm. finally, a resasonably sized PR

### #472 · stack position 70 · `stack/node-124-drawer-membership`

**feat(big_cabinet): drawer membership on Keyline: roles, Links, rotation (ADR 073 layer 6)**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T12:00:26Z
  > lgtm

### #474 · stack position 71 · `stack/node-127-drawer-listing`

**feat(big_cabinet): drawer listing worker over the certificate walk (ADR 073 layer 5)**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T12:09:50Z
  > lgtm but I'm curious if indeed a worker + projection is the best shape for listing. if we were to assume we'd be adding a proper graph database for the keyline graph...first of all, how often do these point queries show up? also, from the queries, how much of the table do they scan? because if the kind of operations we have are better served by live queries on the hive, the projection might be a liablity.

### #476 · stack position 72 · `stack/node-129-node-on-hive`

**feat(big_node): boot big_hive and attach over big_hive_iroh (2c steps 1 and 3, WIP)**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T12:50:25Z
  > lgtm
Threads:
- `src/big_cabinet/doc/access.rs:113`
  **dman-os** 2026-12-17T12:36:34Z
  > okay so i'm seeing this and other Listing::catch_up and how they're used and they seem dubious. Especially the Listing one which is...called on any incoming request's thread?? how does it work concurrently?
- `src/big_cabinet/keyline_drawers/follow.rs:2`
  **dman-os** 2026-12-17T12:39:52Z
  > pulls it how? this sounds like a dialer's job...opening a big sync session to the group part of the darawer on  the remote. is this module what puppeteers the interest machinery? unreadable doggerel these descriptions
  >  
- `src/big_cabinet/keyline_drawers/host.rs:1`
  **dman-os** 2026-12-17T12:42:21Z
  > i prefered the file per method approach of the old drawer impl. let's make sure to adopt that to our services, file per related methods like an http handler

### #484 · stack position 73 · `stack/node-138-realm-proxies`

**feat(big_cabinet): realm proxy groups and devices on the node (ADR 073 s7)**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T20:02:14Z
  > lgtm
Threads:
- `src/big_cabinet/keyline_drawers/listing.rs:194`
  **dman-os** 2026-12-17T15:00:40Z
  > uhh, why is big cabinet knowing about blob concerns?? let's audit to check where else we've had this kind of mixing. big blobs should build on big cabinet. i.e. drawers should offer generic faclilities for meta docs and so forth to enable future enhancments the same way blobs are an enhancment on drawers
  **dman-os** 2026-12-17T15:01:48Z
  > in other words, drawers are the sync and acl unit for content in the system with content being docs, blobs, insert-future-thing. let's make sure this is respected

### #606 · stack position 74 · `stack/node-145a-doc-founding`

**refactor(big_cabinet): one founding path for every document, seeded by construction**

Reviews:
- **dman-os** `COMMENTED` 2026-12-18T18:42:37Z
  > lgtm

### #607 · stack position 75 · `stack/node-145b-cabinet-wasm`

**refactor(big_cabinet,sqlite_rs): cabinet on wasm32 with the sqlite browser aliases**

Reviews:
- **dman-os** `COMMENTED` 2026-12-18T21:02:46Z
  > lgtm

### #608 · stack position 76 · `stack/node-145c-facade-port-asks`

**refactor(big_hive,big_cabinet): one Document machine per document; the welcome proof binds to the device**

Reviews:
- **dman-os** `COMMENTED` 2026-12-18T21:18:39Z
  > lgtm
Threads:
- `src/big_hive/hub/driver.rs:1`
  **dman-os** 2026-12-18T21:12:22Z
  > once again, i'm thinking if the command based sans io thing can be improved by the old big_repo/traps.rs 

### #609 · stack position 77 · `stack/node-145d-realm-groundwork`

**refactor(big_node): big_node splits into big_node_core, the realm line ports into it, wasm32 groundwork**

Reviews:
- **dman-os** `COMMENTED` 2026-12-18T21:44:27Z
  > lgtm
Threads:
- `src/service_port_rs/web.rs:1`
  **dman-os** 2026-12-18T21:41:21Z
  > where's this baby tested?

### #610 · stack position 78 · `stack/node-145e-webnode-wasm`

**feat(big_blobs,big_node_core,big_node_web): big_blobs native split, wasm contracts, the browser node**

Reviews:
- **dman-os** `COMMENTED` 2026-12-18T23:02:54Z
  > lgtm
Threads:
- `src/big_blobs/encrypt/serve.rs:1`
  **dman-os** 2026-12-18T22:00:20Z
  > how performant is our encryption in the browser? are we doing it in wasm? if so, with xpolychacha be better? does the encryption envelope allow other schemes?
  **dman-os** 2026-12-18T22:07:02Z
  > how's our testing story for encryption especially amontst the changes?

### #611 · stack position 79 · `stack/node-145f-nodule-e2e`

**test(big_node,big_blobs,big_cabinet): nodule e2e suites ported onto realms, the core layout and the facade**

Reviews:
- **dman-os** `COMMENTED` 2026-12-18T23:04:39Z
  > lgtm

### #532 · stack position 80 · `stack/node-145-converge`

**feat(big_automata_sqlite,big_hive): part-store namespaces, local-only heads/access handles and the convergence's tail fixes**

Reviews:
- **dman-os** `COMMENTED` 2026-12-18T23:19:51Z
  > lgtm
Threads:
- `src/proptest-regressions/keyhive_driver/tests/generative.txt:1`
  **dman-os** 2026-12-17T20:05:04Z
  > more gone stuff?
- `src/big_automata_rpc_core/namespace.rs:22`
  **dman-os** 2026-12-18T23:15:40Z
  > so this ensures that the payloads are lexicon values yes? because otherwise, using an NSID just for an id would be misleading
Conversation:
- **dman-os** 2026-12-18T16:24:39Z
  > Re-cut by the PR marshal. This PR used to carry the whole convergence (#464's base .. `d13c7c7ed`): 155 commits, 634 files, including content from a dozen sibling branches that were never linearised into the stack.
  > 
  > It is now the last of seven layers, all cut at commits that already exist on `stack/node-145-converge`'s first-parent chain — nothing was rewritten, so the branch tip is still `d13c7c7ed` and the tree is unchanged. Its base moves to #611; the six layers below are #606 (doc founding), #607 (node-143, cabinet on wasm32), #608 (one Document machine per document), #609 (b2-groundwork: big_node_core split, wasm32 groundwork), #610 (node-144: browser node) and #611 (node-136: nodule e2e ports).
  > 
  > What remains here is the tail: the part-store namespace merges (`3876495f7`, `cdff8e101`, `518d9b592`) and four fix-ups — 17 commits, 210 files, +4897/−1742. Of those, 7 are new to review; the other 10 were lgtm'd inside #522.

### #533 · stack position 81 · `stack/node-146-blobs-in-hive-store`

**refactor(big_blobs): the blob parts are the org.townframe.blobs namespace of the hive's part store**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T21:02:46Z
  > lgtm

### #534 · stack position 82 · `stack/node-147-blob-transfer-stall`

**fix(big_blobs): a drawer member on another node receives a referenced blob's bytes**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T21:04:54Z
  > lgtm

### #536 · stack position 83 · `stack/node-148-webnode-executor`

**feat(big_node_web): run Wasm nodules in the browser worker**

Reviews:
- **dman-os** `COMMENTED` 2026-12-19T00:12:54Z
  > lgtm
Threads:
- `src/big_nodule_blobs/lib.rs:63`
  **dman-os** 2026-12-19T00:11:43Z
  > let's make sure to discuss the lifecycle of incoming carts and how they're verified

### #537 · stack position 84 · `stack/node-149-relay-peers`

**feat(big_node_web): attach relay-only peers with sealed endpoint key**

Reviews:
- **dman-os** `COMMENTED` 2026-12-19T00:13:55Z
  > lgtm

### #538 · stack position 85 · `stack/node-150-drawer-invites`

**feat(big_cabinet,big_hive,big_node): keyhive-native drawer invites (ADR 077)**

Reviews:
- **dman-os** [`COMMENTED` 2026-12-19T20:38:21Z](https://github.com/dman-os/townframe/pull/538#pullrequestreview-6423062638) on `7a1309d0b`
  > lgtm

Threads (dman-os, 2026-12-19 UTC; all six unresolved, the first marked outdated):

- [10:48:16 · `.github/workflows/checks.yml:93`](https://github.com/dman-os/townframe/pull/538#discussion_r4987454402)
  > this is running clippy yes? if so, can't we remove the clippy from the pre-commit job?
- [10:49:28 · `.github/workflows/checks.yml`](https://github.com/dman-os/townframe/pull/538#discussion_r4987458556)
  > are we sure all the random/weired tests we have now are running? i know that benches are elsewhere but what about the web fixtures and stuff?
- [10:50:27 · `docs/adrs/2026-12-05-keyhive-native-invites.md`](https://github.com/dman-os/townframe/pull/538#discussion_r4987461219)
  > okay so we have missing adrs/fdrs and other docs from across mothership-alpha and p3N and other worktrees for townframe. look especially in .claude repos and other worktree creations because...important ADRs are missing and I was able to find one on alpha but now I'm worried about what else could be missing
- [11:01:08 · `src/big_blobs/drawers.rs:411`](https://github.com/dman-os/townframe/pull/538#discussion_r4987493593)
  > hmm, shouldn't there be a hierarchy of what drawer should be preferred? because if we're editors in a drawer that the document is rooted in, that should be preferred.
- [11:07:14 · `src/big_cabinet/keyline_drawers/invites/doc_ops.rs:83`](https://github.com/dman-os/townframe/pull/538#discussion_r4987516275)
  > why the fuck do we have this here when this should be going through the document service??
- [11:07:31 · `src/big_cabinet/keyline_drawers/invites/doc_ops.rs`](https://github.com/dman-os/townframe/pull/538#discussion_r4987518438)
  > why are we not using the document service???

## 4. Review records that live outside the stack (closed PRs)

### #540 · `review/mirror-pr-359-sqlite` → base `review/mirror-pr-341-peer-sync` (closed 2026-12-18T15:15:12Z)

**feat(big_automata_sqlite): SQLite part store and peer cursors (review mirror of #359)**

Reviews:
- **dman-os** `COMMENTED` 2026-12-10T08:55:17Z
  > lgtm
Conversation:
- **dman-os** 2026-12-18T15:15:11Z
  > Closed by the PR marshal. This branch is not in stack 166; its commits already land with the stack (carried by a stack layer), so the PR is redundant. The branch is kept and the diff stays reviewable here.

### #541 · `review/mirror-pr-341-peer-sync` → base `review/mirror-pr-341-base` (closed 2026-12-18T15:15:15Z)

**feat(big_automata): per-peer sync machine (review mirror of #341)**

Reviews:
- **dman-os** `COMMENTED` 2026-12-18T18:34:41Z
  > lgtm, would have appreaciated the clarity of what's in here when reviewing the other PRs
Threads:
- `src/big_automata/scaling.rs:1`
  **dman-os** 2026-12-18T17:57:52Z
  > this should maybe be in a utils.rs file with other small things?
Conversation:
- **dman-os** 2026-12-18T15:15:14Z
  > Closed by the PR marshal. This branch is not in stack 166; its commits already land with the stack (carried by a stack layer), so the PR is redundant. The branch is kept and the diff stays reviewable here.

### #341 · `stack/automata-18-peer` → base `stack/automata-17-part-lifecycle` (closed 2026-12-18T16:23:15Z)

**feat(big_automata): per-peer sync machine (PeerSync), replay lanes, module structure**

Reviews:
- **dman-os** `COMMENTED` 2026-12-01T00:06:30Z
  > wip
Threads:
- `src/service_client_native_rs/xrpc.rs:1`
  **dman-os** 2026-11-30T03:15:53Z
  > this feature flag seems misnamed, os-tcp might be a better name
- `src/big_automata/benches/instr.rs:1`
  **dman-os** 2026-11-30T03:18:12Z
  > so this crate is a text fixture yes? maybe it should be a subdir or dev-dep of big_automata? bit misleading here
- `src/big_automata_iroh/client.rs:1`
  **dman-os** 2026-11-30T03:28:19Z
  > this violates the big_xxx_core pattern that we have because typed clients must now depend on the whole big_automata_iroh crate to get the types. create big_automata_rpc_core to contain the service core protocols and then this one be called _rpc instead of iroh (it's not iroh specific right, adding more transports to the service_utils_rs gives it that transport right? is there anything iroh specific about the big_automata service? also, our service approach might have been a bit fucked. check how the big_xxx crates are composed into a single router by the big_node or whatever. we must have all of these services on a single node being offered nicely on a single router and stuff. if the service_utils_rs code doesn't facilliate this, let's discuss 
- `src/big_automata/benches/wall.rs:18`
  **dman-os** 2026-11-30T03:31:03Z
  > steelman why you chose divan over criterion
- `src/big_automata/driver/facts.rs:1`
  **dman-os** 2026-11-30T03:33:25Z
  > this is nice
- `src/big_automata/driver/tests/mutual.rs:1`
  **dman-os** 2026-11-30T03:54:00Z
  > so these law systems, is it reusable so that sync backend implementors can plug their impl in it (along with some form of fixture generator/helpers) and then assure that their implementation respects the law. or maybe this is enabled by other suite?
Conversation:
- **dman-os** 2026-12-18T16:23:14Z
  > Closed by the PR marshal while re-cutting stack 166 for the landing at #538.
  > 
  > This branch is a dead end: 0 of its 222 commits over `main` are in the landing history of #538's head. Stack 166 linked it between #329 and #359, but #359's head descends from #329's head directly, not from this one — the work this branch carried was rebuilt inside #359's branch (216 of the 222 commits match a commit in the landing tree by subject). The review record for that tree is #540 (identical tree, lgtm 2026-12-10).
  > 
  > Branch kept; the diff stays reviewable here.

### #522 · `stack/automata-167-facade-port-asks` → base `stack/automata-168-reconcile` (closed 2026-12-18T16:23:18Z)

**feat(big_hive): facade port asks, certificate reads, group reservations, one endpoint per node, census, founder claims, build and nix fixes**

Reviews:
- **dman-os** `COMMENTED` 2026-12-17T11:42:52Z
  > lgtm
Threads:
- `src/proptest-regressions/hub/sim/cases.txt:1`
  **dman-os** 2026-12-17T11:05:46Z
  > why is this PR removing all the proptest regressions?
Conversation:
- **dman-os** 2026-12-18T16:23:17Z
  > Closed by the PR marshal while re-cutting stack 166.
  > 
  > #464's head does not descend from this PR's head: its recorded base commit `c5c182d34` predates the commits automata-167 moved after #464 was branched. Keeping both in one landing chain would have re-applied this PR's changes inside #464's squash, so the link is cut and #464 is re-pointed at #521 (`stack/automata-168-reconcile`).
  > 
  > Nothing is lost. All 67 commits of this PR's layer land with the stack: 12 inside #464's new layer, 4 in #476, 10 in #484, 26 in the new node-145b layer, 3 in node-145c, 10 in the node-145 tail (#532 after the cut) and 2 in #536. Your lgtm here is the review record for them, so they are not on the must-review list.
  > 
  > Branch kept; the diff stays reviewable here.

### #459 · `stack/node-113-drawer-scenarios` → base `stack/automata-159-closure-filter` (closed 2026-12-18T15:15:32Z)

**test(drawer_scenarios): the drawer design (ADR 073) pinned on Keyline's evaluator**

Conversation:
- **dman-os** 2026-12-18T15:15:32Z
  > Closed by the PR marshal. This branch is not in stack 166 and its commits are NOT all in the stack's history; the missing work is tracked for a completeness layer before stack 166 lands. The branch is kept and the diff stays reviewable here.

### #539 · `review/mirror-pr-459-drawer-scenarios` → base `review/mirror-pr-459-base` (closed 2026-12-18T15:15:53Z)

**test(drawer_scenarios): pin the drawer design on Keyline (review mirror of #459)**

Conversation:
- **dman-os** 2026-12-18T15:15:52Z
  > Closed by the PR marshal. This branch is not in stack 166 and its commits are NOT all in the stack's history; the missing work is tracked for a completeness layer before stack 166 lands. The branch is kept and the diff stays reviewable here.

## 5. What is not reviewed, and what does not land

### 5.1 #538, original tip contents

**#538 `stack/node-150-drawer-invites` (stack position 85).** The initial snapshot missed the review submitted during landing. §3 records the LGTM and six threads. The 33 original commits were:

- `7a1309d0b` docs(big_automata_rpc_core): fix fingerprint example imports
- `1c87e35e6` fix(big_hive): wake missing-card rounds without requesting another pull
- `3e1e0e153` docs(ledger): record realm-first dialing and session gaps
- `799657b2b` test(node): dial drawer realm proxies across every linked pair and cover cross-realm isolation
- `220a55fda` fix(cabinet): check Keyline edit standing in writes_in
- `b1c0e4987` instr(big_hive): name the serving individual and the own_events filter in serve timing
- `fc505d837` test(big_hive): settle the grant chain before snapshotting a refused revoke
- `8e3d31774` fix(node): spell Arc clones in the e2e write-readiness harness
- `81b50cd8b` fix(cabinet): require active listings for writes and branch backlinks
- `05c500682` fix(cabinet): catch up local drawer authority before writes
- `cd60ad555` fix(ci): repair RPC contracts and rely on hive stress reports
- `2c804b9a6` fix(hive): complete full rounds on one-sided contact
- `30f9175b3` test(big_hive): report the stalled one-sided contact phase
- `4ad4114cc` ci: fix JUnit artifact path and separate foundation caches
- `40e4fba21` ci: split automata and hive tests and keep test output in JUnit
- `50ef8959e` fix(ci): unblock nodules validation and stabilize CLI assertions
- `4a1acd92a` fix(big_automata_web): the browser host follows the namespaced part store
- `746709db9` fix(service_client_native_rs): tokio's net is a unix dependency
- `09bc4c4a0` fix(cargo): compile wasm32-unknown-unknown C dependencies with clang
- `15a246b0e` fix(service_utils_rs): the sample protocol needs irpc's rpc feature
- `94e5e322d` fix(service_client_native_rs): the Unix descriptor socket needs tokio's net feature
- `c5e9ed0ac` fix(big_hive): test-support enables big_automata's test-support exports
- `e9d46788a` chore(big_blobs_core,wash_plugin_sqlite): last base lints the workspace clippy denies
- `b9d18959c` fix(sqlite_rs,big_blobs_native): compile every target without the unused-warning denials
- `43230ef6e` chore(big_blobs,big_cabinet): clear test-target clippy warnings
- `7b33c9ae4` chore: clear the base clippy warnings the lint job denies
- `a7a5b4c21` chore(wash_plugin_wflow): drop await-holding expectations the toolchain no longer fulfils
- `43bda226b` chore(big_blobs,big_nodule): regenerate stale SQLite query bindings
- `27a3487b4` fix(big_cabinet): box the discovered bid and key-sort realms for CI clippy
- `56ac7fe90` docs(ledger): record the mothership verification and the base-level red gates
- `284d4f33e` test(big_node): a second invitee admitted through her own bid joins the drawer
- `82e4afa25` refactor(big_cabinet,big_node,docs): drop invite admission caps and HTTPS dnode transports
- `6f7022cb8` feat(big_cabinet,big_hive,big_node): keyhive-native drawer invites (ADR 077)

### 5.2 #359 has no lgtm on the PR, and does not need one

**#359 `stack/automata-19-sqlite` (position 18).** No lgtm on the PR itself. Its 182 commits are covered twice: the closed mirror #540 was lgtm'd on the same head commit (`8a21e2a5`, 2026-12-10), and the operator's lgtm on #430 (2026-12-08) has the layer's commits in its tree. If a PR-level mark is wanted for the record, one sentence on #359 is enough.

### 5.3 The completeness layer that was promised

These branches were closed by the marshal on 2026-12-18 with "the missing work is tracked for a completeness layer before stack 166 lands". There is no such layer in stack 612. This is what is actually missing. "Own layer" is the branch's recorded base up to its head; "not landing" is the part of that layer whose commit subject appears nowhere in `main..#538` (commits that are already on `main` are not counted).

| PR | branch | own layer | not landing | what it is |
|---|---|---|---|---|
| #364 | `stack/node-98-relay-ingest` | 105 | 105 (see below) | the micros nodule and core cartridge as they stood on node-98; the landing carries the same crates by another route |
| #451 | `stack/node-109-web-boot` | 1 | 1 | `feat(big_node)`: socket and TCP listeners behind a `listeners` feature |
| #452 | `stack/node-110-native-boot` | 1 | 1 | `feat(big_node)`: the wasmtime host and directory bindings behind a `wasmtime-host` feature |
| #453 | `stack/node-111-n0-time` | 2 | 2 | the node crates' timers, clocks and spawn taken from `n0_future`; INSTR samples timed with `n0_future`'s clock |
| #456 | `stack/node-112-ci-cache` | 2 | 2 | CI: drop the native matrix lane, doctests in their own job, print the nextest archive size (then drop that measurement: 2.7 GB, measured) |
| #459 | `stack/node-113-drawer-scenarios` | 707 | 4 | `src/drawer_scenarios`: ADR 073 drawer scenarios on Keyline's evaluator — the builder with the Q1–Q15 probes, the standard drawer / descriptor discovery / section 4 listing, parent-child links and the rotation catalogue, realm proxy group / invites / compromise. The crate is absent from the landing tree. |
| #460 | `fix/436-inventory-race` | 1 | 1 | `test(big_node)`: the blob e2e awaits each worker output instead of inferring it from part membership |
| #477 | `stack/node-130-daycli-drawers` | 2 | 2 | `feat(day_cli)`: drawers and dump on the Keyline drawer host; list every drawer as the operator; scoped handles carry access levels |
| #480 | `stack/node-132-two-hive-fixture` | 4 | 3 | `big_hive_iroh::testing::Peer`, the two-hive link over loopback iroh (feature `test-support`); the doc peer e2e ported onto it; blob revocation over a two-hive link; lazy owner id |
| #481 | `stack/node-133-drawer-cross-node` | 6 | 6 | the same `Peer`; cross-node Keyline drawer scenarios; the revoked receiver refused the owner's part-store summary; deletes `big_repo`'s drawer peer e2e and `peer_net` |
| #488 | `stack/node-142-opfs-blob-store` | 12 | 0 | nothing: its only unmatched commits are `main`'s own CI commits (#486, #523, #527) |

#364 in detail: of the 92 files its layer touches, 62 exist in the landing with different content and 21 are absent. The 21 are 17 files under `src/big_cabinet/drawer/*` (the old drawer module the landing replaces with `keyline_drawers`), 3 under `src/big_repo` (the landing deletes that crate outright), and `docs/scratch/relay-keyhive-ingest.md`. The lane parked the relay-ingest pins on purpose ("stay here as draft for automata's big_hive backlog (ADR 005 §2)"). So #364's real remainder is that scratch note and its two pins, one of which is moot now that `big_repo` is gone.

Two flake bumps inside #459 (`chore(flake): mbx 1.30.0 to 1.31.0 (#423)`) are already on `main`.
Every own-layer commit whose subject is absent from the landing (the layer is the recorded base up to the head):

<details><summary>#364 <code>stack/node-98-relay-ingest</code></summary>

- fix: big_repo's ciborium dev-dependency is in Cargo.lock; the relay ingest note states when it was updated
- docs(scratch): relay keyhive ingest: any connected peer can found documents and park pending events, no bound
- test(big_repo): pin that a peer with no standing can found documents and park pending events via unsolicited SyncOps
- test(big_node): reboot tests keep the blob store with the database
- test(big_node): the nodule artifacts test follows its own cartridge's retention
- fix(big_ndk_testing): host the core cartridge's wasm nodule with the production executor
- chore(wire): bless the wire surface of the body mint parents, micro uses and the privilege set
- fix(big_node): the nested guest build goes through the cargo on PATH, the mbx shim
- chore(guardrails): bless the public API of the micros layer; the guest workspace's debt exemption is paid; fix(micros_nodule): a handle retracts itself
- refactor: keep the long functions under the module budget, and group the guest workspace's internal crates
- test(big_node): the core nodule's workload mount, the unprivileged core grants, the revoked micro drawer, and the 0.3.0 pin
- fix(big_nodule): core's dispatch privilege names only methods that are privileged for dispatch
- fix(big_node): method_lexicon is a dependency, and the grants test names a slice
- fix(big_nodule): the service no longer holds the authority client the shared presenter replaced
- fix(micros_nodule): scopes_wire already is a value
- fix(micros_nodule): drop unused imports
- chore: big_node's lock entry names micros_nodule
- fix: compile fixes for the cartridges read, the core handle scope and unused imports
- feat(dispatch): a scope's privilege is the set of privileged methods it reaches
- test(big_node): the micros nodule mints a micro's handles and re-mints them when a grant moves
- feat(big_node): the core cartridge carries the micros nodule, built and embedded by a build script
- chore: lockfiles for the micros nodule crates
- feat(micros_nodule): the micros nodule's handlers and guest
- feat(dispatch): dispatch's mint is routable with a body parent; core's delivered handles are delegator-wide; an identity may be a mint parent
- feat(nodule): the micros actor stands on a drawer granted to a cartridge that ships a micro
- refactor(big_nodule_core): lower one uses map to scopes with RoutineScopes::lower
- feat(cartridges): a nodule reads an install's envelope on a privileged grant of resolveCartridgePin
- feat(big_cartridges_core): a micro declares its uses, as a routine does
- refactor(big_nodule_core): the actor segment of an id lives where a wasm guest can derive it
- test(authority): a body capability is the parent of a docs, drawers and blobs mint
- fix(blobs): import Authorization where the mount uses it
- feat(authority): mint methods take an optional body capability as the handle to mint from
- instr(big_nodule): log the authority, signer and scope behind each Denied an install can return
- refactor(big_nodule): move the shutdown unbind next to the claims it mirrors
- refactor(big_nodule): follow dispatch's claims from its own module; move the router tests out of line
- test(day_cli): status --json shows the core nodule's requests resolved
- test(big_node): the core nodule's requests for nodules methods resolve after boot
- test(big_dispatch): register the same state twice in the claims test
- feat(big_nodule): reconcile when the claims a request resolved against move
- test(big_cabinet): split mirrored() cost into the list read and the projection query
- perf(big_cabinet): mirrored() loads projected drawers in one query and drops the descriptor doc once the meta part carries it
- test(big_node): clone the repo Arc explicitly
- test(big_node): compare drawer doc heads for the known roster stream
- test(big_node): a known drawer's roster streams without mirroring it
- test(big_cabinet): measure mirrored() on a node that knows many drawers
- feat(big_cabinet): mirrored() carries the meta group and descriptor doc of every known drawer
- docs(scratch): give the two scratch notes the metadata guardrails lint requires
- test(big_nodule): the docs service names a holder refusal Denied
- test(big_nodule): present the child's handle as the parent under the parent's dispatch credential
- test(day_cli): the node's core cartridge is 0.2.0 and holds the micros grants
- test(big_nodule): the parent is refused the handle narrowed onto its child
- docs(scratch): correct what a reader of D learns; the public front group; where the causal checkpoint worker is still needed
- docs(scratch): upstream keyhive and keyline re-check: delegation, seating, invites and what the granter learns
- docs(scratch): keyhive source answers on group leaks, relays, delegations, discovery and the invite ticket
- docs(scratch): granting a drawer to a person, identity resolution, per-context groups and ATSMS prior art
- docs(scratch): the operator's calls on dependencies, substitution and public reads
- docs(scratch): identity layers: actors, identities and keyhive principals, for review
- docs(scratch): catalogue of cross-cartridge dependencies, direct versus NSID-based, and co-provision options
- feat(big_nodule): delivered handles carry USE | NARROW | DELEGATE
- fix(big_node): the micros actor stays beside nodules, and the core cartridge mints from delegators bound to it
- chore: bless the public API of the actor capability and the privileged grant
- feat(big_node): the node grants its core cartridge the micros methods, and privileged reads accept them
- feat(big_ndk): a nodule is told its own actor capability
- style: rustfmt the working mount
- chore: bless the public API of the working mount and capability retraction watch
- refactor(big_nodule_wasm): start a component in its own method
- feat(big_blobs): the working mount and materialize for blobs (ADR 051 §2)
- chore: bless the public API of the holder-checked resolve
- fix(big_cabinet): a body capability resolves only for the actor the call's credential is bound to
- test(big_node): pin that a body capability presented by an actor it is not bound to is refused
- docs(scratch): the operator's review of ADRs 047, 051-053, the CLI questions and the next features
- fix(big_nodule_wasm): a fault's stdio tails stay node-side, out of the 502 body
- chore: bless the public API of the guest fault types
- feat(big_nodule_wasm): capture each workload's guest stdio, tag it by cartridge, tail it into faults
- feat(big_nodule_wasm): a guest trap is a fault carrying its frames and component hash
- build: pin the wash-runtime fork at the guest stdio hook and P3 trap propagation
- test(day_cli): status --json shows the core nodule
- test(day_cli): a fresh node's status and dump show its core cartridge
- chore: bless the public API of the core cartridge layers
- fix(big_cartridges_core): the Component size expectation holds on 64-bit targets only
- build(big_nodule_core): the nodule contract crates build for wasm32-wasip3
- refactor: the micros actor opens with the nodule service; install tests get their own e2e module
- chore: regenerate the drawer SQL, wire surfaces and method_lexicon snapshots
- test(day_cli): the exec probes read grant requests, whose fresh-node answer is fixed
- test(day_cli): a fresh node lists only its core cartridge's nodule
- fix(big_nodule): a restarted nodule service reopens the core nodule as the micros actor
- test(big_node): a node installs its core cartridge at boot and a reboot keeps the install
- docs(scratch): ADR 053 accepted, the micros subsystem actor, and the core cartridge layers
- feat(big_nodule): the core nodule acts as the micros subsystem actor and is enabled by its install
- refactor(big_nodule): the uses-to-scopes lowering moves to big_nodule_core for the micros nodule
- docs(adr): 052's micros actors live under a top-level micros subsystem actor
- docs(adr): 052 is framed as the node managing micros and Clay running them; 053 accepted
- feat(big_node): the core cartridge is published and installed by the node at boot
- feat(day_cli): node.json's listen.tcp serves XRPC over TCP from day node serve
- chore(day_cli): rustfmt the known-drawers handle and the peers add line
- chore(big_node): bless the node info drawers' API and the day CLI reference
- test(day_cli): dump node lists the node's own drawers with their roles
- feat(big_node): getNodeInfo reports the node's present, originated and config drawers
- feat(authority): a nodule opens child actors and introduces narrowed handles to them
- docs(scratch): ledger entries for the micros nodule, the core cartridge, node-78/79, D83/D84 and the SDK on day_node
- docs(adr053): the core cartridge, the node's built-in surfaces as a cartridge
- docs(adr052): the micros layer is a nodule in the core cartridge; the SDK builds on day_node
- docs(adr052): the actor capability never reaches the guest; claytxt agrees on the egress listener
- docs(adr052): state the design without reference to its drafting brief
- docs(adr052): the node hosts micros, attach and one node client

</details>

<details><summary>#451 <code>stack/node-109-web-boot</code></summary>

- feat(big_node): put the socket and TCP listeners behind a listeners feature

</details>

<details><summary>#452 <code>stack/node-110-native-boot</code></summary>

- feat(big_node): gate the wasmtime host and directory bindings behind a wasmtime-host feature

</details>

<details><summary>#453 <code>stack/node-111-n0-time</code></summary>

- refactor(instr): time INSTR samples with n0_future's clock
- refactor: take the node crates' timers, clocks and spawn from n0_future

</details>

<details><summary>#456 <code>stack/node-112-ci-cache</code></summary>

- ci(tests): drop the nextest archive size measurement (2.7 GB, measured)
- ci: drop the native matrix lane, run doctests in their own job, print the nextest archive size

</details>

<details><summary>#459 <code>stack/node-113-drawer-scenarios</code></summary>

- test(drawer_scenarios): realm proxy group, invites and compromise scenarios
- test(drawer_scenarios): parent/child links and the rotation catalogue
- test(drawer_scenarios): the standard drawer, descriptor discovery edge and the section 4 listing
- test(drawer_scenarios): scenario builder over Keyline's evaluator, with the Q1-Q15 probes ported
- chore(flake): mbx 1.30.0 to 1.31.0 (#423)
- chore(flake): mbx 1.30.0 to 1.31.0 (#423)

</details>

<details><summary>#460 <code>fix/436-inventory-race</code></summary>

- test(big_node): blob e2e awaits each worker output (cipher datum, inventory pins) instead of inferring it from part membership

</details>

<details><summary>#477 <code>stack/node-130-daycli-drawers</code></summary>

- feat(day_cli): list every drawer as the operator; scoped handles carry access levels
- feat(day_cli): drawers and dump onto the Keyline drawer host

</details>

<details><summary>#480 <code>stack/node-132-two-hive-fixture</code></summary>

- test(big_blobs): owner id of the linked revocation fixture is lazy
- test(big_cabinet): doc peer e2e ported onto the two-hive link; test(big_blobs): revocation over a two-hive link
- feat(big_hive_iroh): testing::Peer, the two-hive link over loopback iroh (feature test-support)

</details>

<details><summary>#481 <code>stack/node-133-drawer-cross-node</code></summary>

- test(big_cabinet): the shared-doc scene waits on B's supply reaching A's Shared role; todo for the blobs refusal check over iroh
- test(big_cabinet): cross-node scenarios for the Keyline drawers over the two-hive link; the big_repo drawer peer e2e and peer_net are deleted
- test(big_blobs): the revoked receiver is refused the owner's part-store summary call over the two-hive link
- test(big_blobs): owner id of the linked revocation fixture is lazy
- test(big_cabinet): doc peer e2e ported onto the two-hive link; test(big_blobs): revocation over a two-hive link
- feat(big_hive_iroh): testing::Peer, the two-hive link over loopback iroh (feature test-support)

</details>

<details><summary>#488 <code>stack/node-142-opfs-blob-store</code></summary>

- ci: on-demand dispatches group by run id, not by their inputs (#527)
- ci: on-demand command dispatches skip the full jobs too (#523)
- ci: on-demand runs by workflow_dispatch (nextest filter, packages or a command) (#486)

</details>

## 6. Layers whose own lgtm predates the layer

These 17 lgtms (2026-11-27 → 2026-11-30) were written before the automata lane rebased the chain and moved layer boundaries on 2026-12-02. #205's service stack moved into #164's layer; #164's own reviewed diff was a one-file ledger change and is now four commits over 59 files. Their current commits are inside the tree lgtm'd on #430 (2026-12-08), so nothing unreviewed lands, but no one has re-read these diffs in their current shape.

| PR | own lgtm | earliest lgtm'd tree holding its current commits |
|---|---|---|
| #164 | 2026-11-27T17:18:18Z | #430(4) |
| #165 | 2026-11-27T22:10:44Z | #430(1) |
| #167 | 2026-11-28T03:41:35Z | #430(4) |
| #186 | 2026-11-28T16:18:34Z | #430(1) |
| #187 | 2026-11-28T17:55:53Z | #430(1) |
| #188 | 2026-11-29T23:09:05Z | #430(3) |
| #200 | 2026-11-29T23:46:08Z | #430(2) |
| #201 | 2026-11-29T23:52:11Z | #430(3) |
| #202 | 2026-11-30T00:12:52Z | #430(7) |
| #204 | 2026-11-30T00:22:59Z | #430(10) |
| #205 | 2026-11-30T02:38:29Z | #430(4) |
| #215 | 2026-11-30T02:55:12Z | #430(14) |
| #291 | 2026-11-30T02:58:32Z | #430(5) |
| #328 | 2026-11-30T03:02:17Z | #430(2) |
| #329 | 2026-11-30T03:06:50Z | #430(5) |
| #330 | 2026-11-30T03:05:18Z | #430(3) |
| #331 | 2026-11-30T03:01:02Z | #430(1) |

## 7. How this stack gets landed

The procedure is the one in `.agents/skills/pr-stacks/SKILL.md` ("Review and merge") and `docs/scratch/pr-marshal-ledger.md` ("How to land a stack", learned 2026-11-25). It still holds:

1. Every PR in the range must be open and not a draft; the stack merge refuses drafts. 84 of the 85 are drafts today, and un-drafting each one fires `ready_for_review`, which starts full CI on it. On 2026-11-25 that produced 184 runs and held the runners for three hours. `main` has no branch protection, so nothing requires those checks: cancel the runs as soon as the PRs merge.
2. Merge the cut point with `PUT /repos/dman-os/townframe/pulls/{n}/merge-async`, `merge_method=squash`, `sha=<head>`, then poll `GET .../merge-async/{uuid}`. Merging a layer merges every open PR below it, one squash commit per PR. `gh stack merge <n>` (gh-stack 0.3.0) drives the same endpoint and is now all-or-nothing; the ledger's note that `gh stack merge` failed twice predates that.
3. Wait until every PR's `head.sha` equals its branch ref before sending the merge; checked now, all 85 match.
4. Verify by tree: each squash commit's tree must equal its layer branch's tree.
5. Pitfalls that still stand: never move a stacked PR's branch to a commit with nothing over its base (GitHub closes it and will not reopen it); a PR record stuck on an old head is repaired by pushing the recorded head and then the real tip; if the stack wedges, `gh stack unstack <n>`, land one PR at a time with tree checks before and after, then re-link.
6. Afterwards: stack 551 (wflow followed by automata's QuickJS and forge work) was based on `stack/node-150-drawer-invites`. Its first PR was retargeted to `main`; elect a review section before restacking.

State against that procedure:

- The bottom PR's recorded base is `main@d52cc36f` (2026-12-01). `main` is now `9f05714ab` (2026-12-03), three commits ahead (#486, #523, #527), all touching only `.github/workflows/checks.yml`. A squash landing applies each layer on top of current `main`, so no rebase is needed for that; the tip's green run is against the older base.
- Tip #538 is green: checks, bench and title check all pass on `7a1309d0b`.

## 8. What I would do next

1. Superseded: #538 was reviewed during landing (see §3).
2. Decide about the completeness layer (5.3): which of #364, #459 and the small ones come back as a layer before the landing, which become follow-ups, and which are superseded by the node rewrite in #609 and can be dropped.
3. Decide whether the 17 moved layers get a second read as diffs. My read: no, the tree coverage is sound; #164 is the one I would look at, because it now carries the service stack.
4. Triage the 48 open threads into "before the landing" and "follow-up". Many of the #188–#215 ones already have written answers in `docs/scratch/automata-review-research.md` and `docs/scratch/big-hive-remaining-work.md`, both of which are in the landing tree.
5. Then un-draft, merge #538 with merge-async (squash), cancel the CI runs it starts, verify each squash by tree, and update `docs/scratch/pr-marshal-ledger.md` with the landing.

## 9. Method

- PR data: `gh api graphql` for stack entries, reviews (with `commit.oid`, to see which head an lgtm was written on), review threads and comments; `gh api -H 'Accept: application/vnd.github.nebula-preview+json' repos/dman-os/townframe/stacks` for stack identity and history.
- Coverage: all remote refs and every lgtm'd review commit fetched by SHA; a commit counts as reviewed when it is in the history of a commit the operator lgtm'd. Cross-checked with `git patch-id --stable` over `main..#538` against the union of those histories; subject matching gave the same answer.
- A review record is a review by `dman-os` whose body contains "lgtm".

## 10. What to land next, and what blocks what

330 pull requests are open. They form two long lines on `main` and almost nothing else:

| line | root | open PRs | review state | checks |
|---|---|---|---|---|
| **ours** (stack 612 + everything stacked on the tip) | #164 `stack/automata-01-hygiene` | 117 | 83 lgtm, all inside stack 612 | 111 green, 6 red (all above the tip) |
| **intxt → claytxt** | #123 `stack/intxt-01-docs` | 192 | 0 lgtm | 188 green, 4 red |
| old distributed-tasks | #54 `stack/01-automerge` | 8 | 0 lgtm | no checks configured |
| browser-net line on our tip | #576 (stack 581, base `base/diag-heavy-lost-write-net`) | 5 | 0 lgtm | 5 green |
| loose singletons on `main` | #47, #50, #52, #216, #457, #458, #461, #463 | 8 | 0 lgtm | 4 green, 1 red, 3 no checks |

What each landing unblocks:

- **Landing stack 612 unblocks 37 open PRs.** They are the 32 that sit directly or indirectly on `#538` (the node line #542–#563 and its `instr`/`docs` tail, stack 551's 17 wflow + forge-probe PRs) and stack 581's 5 (`base/diag-heavy-lost-write-net` already contains the tip). None has an lgtm; 6 are red: #556, #558, #559, #560, #561, #562 — the "model unnamed cut" chain, four of them non-draft, i.e. the live edge of the node lane.
- **The intxt line unblocks the whole claytxt lane.** Claytxt's 134 open PRs hang off the intxt chain (the first claytxt PR, #254, is based on `stack/intxt-37-node76-fixups`), and stack 605's base `stack/claytxt-114-part-axes` is inside it. Nothing in either lane has an lgtm.
- Nothing else blocks anything: the singletons are on `main` and independent.

Order that buys the most:

1. Land stack 612 once #538 is reviewed and the completeness work in 5.3 is decided. It is the only reviewed, green body of work in the repository, and it releases 37 PRs.
2. Rebase the 37 and fix the red chain (#556, #558–#562) first; it is the node lane's current work.
3. Start the review campaign on the intxt line: it is the single biggest blocker in the repository (135 PRs behind it), and it has had no review.
4. The four green doc singletons (#457, #458, #461, #463) can land any time.
5. Stack 56 stays ignored per the ledger (M2).

## 11. Triage of the 54 open threads (29 PRs of the stack)

### #538 addendum (2026-12-20)

- `check-matrix` **does** run Clippy (`src/xtask/guardrails/matrix.rs`), per feature configuration with `--lib` or `--bins`. The `clippy` pre-commit hook runs `--all-features --all-targets -- --deny warnings`. Not equivalent: retain that coverage in CI if moving it out of local hooks.
- `checks.yml` runs Dayframe Chromium and Bombadil, not the browser suites in `big_automata_web`, `big_hive_web`, `big_node_web` or `iroh_blobs_opfs_web` by name. A target compile is not browser execution. Explicitly require the Daytxt/intxt shell and forge proofs on the candidate; check indirect coverage before assigning new permanent jobs.
- Missing decision records: [recovery inventory](2026-12-20-recovery-and-intxt.md). Do not assume a reference from ADR 077 implies its target landed.
- `writing_drawer` selects the first mirror row, not a ranked writable root. Pin the multiple-drawer case before changing preference. `invites/doc_ops.rs` reads and writes Automerge's `datums` directly. Account for membership-plan atomicity when moving that work behind the document service. These are deferred, not resolved.

### Original triage before the landing (48 threads; priorities superseded by the marshal ledger)

Reader's note: I did not re-read each diff; these are classified from the thread text plus what the landing tree looks like today.

### Fix before the landing (cheap, or tree/API level so that a later fix would rebase the 37 PRs above)

- **#510 — tool output lands in `main`.** Eight `src/big_automata/kit/walk/spec/_apalache-out/*/run.txt` files are in the tip tree. Delete them and ignore the directory.
- **#444 + #494 + #448 — `Send` on the closure APIs is still there.** `src/big_hive/facade/edit.rs` takes `impl FnOnce(&mut Transaction<'_>) -> … + Send + 'static`, `facade.rs` holds `Arc<dyn Fn(…) + Send + Sync>` and `Embedder: Send + Sync + 'static`, and `sqlite_rs` has boxed `Send` closures. The reviewer called this "a major regression compared to big_repo", and the landing deletes `big_repo`, so this becomes the only API. Decide now: fix it in the landing, or land and accept that the fix rebases everything above.
- **#489 — "how come this code is e2e only and not in prod?"** (`src/big_hive/e2e/fragments.rs`.) Worth a look before the landing: if a helper only exists in test code, production is doing something else.
- **#502 — formatting drift on draft layers.** `.pre-commit-config.yaml` exists; make it run fmt and the other cheap checks only, not clippy and the heavy gates, so stacked drafts stop drifting.
- **#494 — profile settings at merge time.** `[profile.dev] debug = "line-tables-only"` and `[profile.dev.package."*"] debug = false` are not in the tree yet; the operator asked for them when the stack merges.
- **#188 — already answered in-tree, needs a reply.** The okv laws now carry L3 (a page ends inside a revision only at a limit) and L5 (hard limits, with a `large_revision` law), which is the answer to "what if a million items live under one rev".

### Discuss now (decisions that determine what lands, or renames that would churn everything above)

- **#444 — "what runs in the event loop and what runs on the client's thread".** The largest open question; it drives the `Send` story above.
- **#489 + #496 + #517 — big_hive readability.** Module flatness, the `Machine` suffix, the verb soup (`hold`, `ready`, `wait_bound`), sans-IO ceremony hiding the logic, and a missing README. These are renames across the crate; done after the landing they collide with all 37 PRs above.
- **#484 — layering.** "Why is big cabinet knowing about blob concerns? Drawers are the sync and ACL unit; blobs build on drawers." An audit is requested, not just a fix.
- **#476 — `Listing::catch_up` concurrency.** "Called on any incoming request's thread?" plus the unreadable `follow.rs` and the request for file-per-method drawer services.
- **#204 + #215 — replay scale.** The protocol assumes 5–12 routes that change rarely; interest-driven object lanes give hundreds that change constantly. Related: byte budgets on replay page reads, surelock instead of mutexes, and whether the Quint machine should drive Rust directly.
- **#205 — transport.** XRPC subscriptions over iroh-http, and IRPC versus the agreed postcard scheme. The same reviewer asked for this PR to be landed on its own, off the stack, so other lanes can rebase.
- **#610 — browser encryption.** "Are we doing it in wasm, would xpolychaCha be better, does the envelope allow other schemes, and what is the test story?" On a layer that is about to land.
- **#536 — incoming cartridges.** Lifecycle and verification of what a node receives.
- **#474 — listing shape.** Worker + projection versus live queries on the hive, if a graph database is coming.
- **#509 — backcompat.** A migration test that boots a previously published node, migrates, then runs tests.
- **#505 — handle healing.** Whether a moved keyhive bricks the handle and forces re-acquisition, or heals it, and what embedders must write.

### Answer and file as follow-up

#200 (stale: "reconstructs access" is gone), #201 (opaque payload bytes), #215 (crate naming), #440 (the `lru` module), #442 (staging table set and cleared in one transaction), #465 (what the boot loop is for), #493 (`xxx_web` crates as fixtures, feature flags versus the matrix job), #509 (helper into `sqlite_utils_rs`), #532 (do NSID payloads really carry lexicon values; the proptest regression file), #504 ("it does move the sedimentree heads"), #608 (a `traps.rs`-style command surface for the hub driver), #609 (where `service_port_rs::web` is tested).

## 12. Landing record (2026-12-19)

Stack 612 is on `main`. `main` was `9f05714ab` before and is `6a2266820bbc` after: 85 squash commits, one per PR, no merge commits.

How it went:

1. All 85 heads matched their branch refs and all were mergeable; the 84 drafts were un-drafted (`gh pr ready`). The runs that started were cancelled afterwards (203 queued runs).
2. `merge-async` from the tip (#538) failed twice with "Merge conflict detected". Cause: the stack was cut at `main@d52cc36f`, and `main` had gained three CI commits (#486, #523, #527) that touch `.github/workflows/checks.yml`, which ten layers also touch.
3. The bottom layer #164 was landed on its own (`79e8555e5d6b`). GitHub then restacked layers 2–17 onto the new `main` by itself and stalled at #359, which it reported as dirty.
4. Layers 18–85 (68 layers) were rebuilt locally as one commit each on the new base, with the merge base pinned to the old base head, and pushed atomically. For 67 of them the new tree differs from the reviewed tree only in `.github/workflows/checks.yml` (main's newer CI, already reviewed on `main`).
5. One layer had a real conflict: **#484** carried an older copy of the on-demand dispatch work (concurrency group keyed by `inputs.*`, guard `inputs.nextest_filter == ''`), which `main`'s #523/#527 replaced (run-id group, guard `inputs.nextest_filter == '' && inputs.command == ''`, with the comment that a long `command` pushes the group past its length limit). The six conflicting hunks were resolved in favour of `main`; the rest of #484's `checks.yml` additions (the new jobs) were kept. The tip's `checks.yml` carries `main`'s run-id group.
6. `merge-async` from the tip then landed the remaining 84 layers in one operation.

Verification: 84 squash commits over #164's commit, no merge commits; each squash commit's tree equals its layer branch's tree at landing time (84/84), and each of those layer trees equals the reviewed tree apart from `main`'s `checks.yml` (and #484's dropped dispatch hunks).

Consequences to pick up:

- The 68 rebuilt layers have one commit each instead of their original histories. Diffs and trees are unchanged; the commits tab now shows a single restack commit per layer.
- The 37 open PRs stacked on the old tip must be restacked: GitHub retargeted the first of them to `main`, and #545 and #546 are dirty as of the landing.
- Stack membership and pre-landing queue above are historical. All 85 landed. The first post-merge cancellation sweep matched PR numbers instead of branch names and missed the restack runs. The corrective pass requested cancellation of 53 more, including one that required force-cancel; the final check showed only the main push running and no new queued runs from 612.
- No additional completeness layer landed. §5.3 is a commit comparison, **not** proof of missing behavior. In particular, `day drawers` and `day dump` already use Keyline listing on `6a2266820`. Evaluate feature parity before porting anything.
