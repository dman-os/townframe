# Stack 612 review findings

Status: landed.
Updated: 2026-12-26; approvals, coverage tables and the landing procedure were removed, and only comments that ask for something are left. The full version is in git history. The [marshal ledger](pr-marshal-ledger.md) says what was done about each.
Owner: nodules lane (PR marshal).
Date: 2026-12-19.
Scope: what the operator asked or objected to on the 85 pull requests of stack 612 (landed 2026-12-19) and on the closed pull requests around it, and the work those closed pull requests held that did not land.

## 3. Review comments, by pull request

Verbatim. "Outdated" means the line moved before the landing. Section numbers are the original ones, because other notes cite them.

### #165 · `stack/automata-02-big-automata`

**refactor: big_automata (rebased onto main, WIP)**

- review: lgtm but only because I wrote it, didn't read

### #188 · `stack/automata-06-rev-okv`

**feat(big_automata): rev stream read contract and okv (memory)**

- `src/big_automata/okv/laws.rs:13`
  - i wonder if we'd underspecified this. is there a hard limit on a page? there should be, what if there are a million items under a rev. what can we do about that? either we must limit the size of a single rev or maybe we can have an in-rev ordering approach and then use `limit`/`cursors` within a single rev? how does the current impl degrade?
  - i'm also interested in how our testing didn't catch this, doesn't proptest have "boundary" probing? what kind of testing could have caught this?
  - i suppose even boundary probing would have issues as long as it didn't choose a number that crashed/OOMed the program

### #200 · `stack/automata-07-part-store`

**feat(big_automata): memory part store**

- `src/big_automata/part_store/laws.rs:12`
  - "reconstructs acccess" has been removed in the latest code, yes?

### #201 · `stack/automata-08-future-form`

**feat(big_automata): FutureForm traits, wasm32 build, blake3 digest**

- `src/big_automata/part_store/laws.rs:1`
  - hmm, how much work would it be to make payloads opaque bytes? does anyone but the sync backend look at them? Keys are opaque, non-utf8 bytes yes?

### #204 · `stack/automata-10-replay-protocol`

**feat(big_automata): replay session protocol (laws, machines, Quint model)**

- `src/big_automata/replay/client.rs:167`
  - a subscription can have a lot of routes, having set based methods instead of incremental mutators might be too inefficent. generally, evaluate any other pieces in the replay protocol that assume 5-12 routes that change infriquently where realistically, we can expect hundreds (due to interest driven live object routes), a set that change everytime an interest opens an object lane

### #205 · `stack/automata-11-service-stack`

**feat(service): drop-as-cancel, typed endpoint identity, wasm iroh client**

- review: consider moving this PR under the others since it doesn't depend on the rest of the stack and can be merged immediately (so that other lanes that work on top of this can rebase)
- `src/service_client_iroh_rs/lib.rs:16` (outdated on the current head)
  - this is a problem. doesn't xrpc have subscriptions?? how do we enable full XRPC support. Also, this is XRPC over iroh-http
- `src/service_client_native_rs/transport.rs:1` (outdated on the current head)
  - i thought we decided to replace IRPC with our own postcard based scheme? is this in the ledger?

### #215 · `stack/automata-12-replay-responder`

**feat(big_automata): replay responder over the part store**

- `src/big_automata_iroh/lib.rs:14`
  - let's consider replacing all mutexes in big hive and below with surelock
- `src/big_automata/replay/spec/server.md:1`
  - is this based on quint rust connect? why wouldn't the quint machine drive rust directly?? 
- `src/big_automata/replay/wire.rs:127`
  - i thought we discussed removing the stringly stuff from service_core_rs. look in the transcript of our discussions around improving service utils rs, looks like you neglected a lot of decisions we made there
- `src/big_automata_iroh/Cargo.toml:1`
  - hmm, this crate might be misnamed since it doesn't just hold the iroh binding but the service protocol itself.
- `src/big_automata/part_store.rs:252` (outdated on the current head)
  - do we have byte budget limits on replay page reads?

### #440 · `stack/automata-24-hive-sedimentree`

**feat(big_hive): sedimentree storage in SQLite**

- `src/big_hive/sedimentree/tree.rs:1`
  - is the lru module from utils_rs relevant here?

### #442 · `stack/automata-25-keyline-eval`

**feat(keyline_sqlite): materialized Keyline evaluation**

- `src/keyline_sqlite/sqlite/migrations/002_materialized_evaluation.sql:18`
  - huh, staging table that's set and cleared in a txn? what are the ramifications of this?

### #444 · `stack/automata-27-hive-document`

**feat(big_hive): the Document machine**

- review: big red
- `src/big_hive/document.rs:257`
  - uhh, so looking at this and Work and Edit and all the other types, the way the big hive is written doesn't make it clear as to what runs inside of it's event loop and what runs on the client's thread. 
  - it's as I feared, all the closure based APIs on the facade require Send! this can't stand and is a major regression compared to big_repo

### #448 · `stack/automata-34-sqlite-exec`

**feat(sqlite_rs): Pool and Inline executors, typed Busy, WIT read transaction**

- `src/sqlite_rs/handle.rs:68`
  - more Send boxed closures! this is bad rust API design and painful to use. We're not using typescript here

### #489 · `stack/automata-36-hive-keyhive-driver`

**feat(big_hive): the Document and keyhive drivers**

- `src/big_hive/document.rs:1`
  - these kind of files could use strucstrike cleanup. like, i'm not easily able to figure out which struct contains which when there's like 20 of them
- `src/big_hive/document/driver.rs:1`
  - previous PRs make better sense in the context of the drivers but I think we can do better for this sans io format to shine better light to the meat of the logic. a lot of the real business logic is hidden down below. I guess we should develop a theory of how we cean improve readability because there's the ceremony, the boilerplate of making them sans-io and there's the actual logic they do and it's hard to tell that apart rn 
  - an easy one is that public things should always be higher in the file. I mean, it's going to be hard to improve the DocumentMachine because it fits well the sans io great but...it's also scattered the logic across a million micro methods which is...mainly because the sans-io. No clue how we can improve this or...idk...how can we adopt such code to be written in a normal procederal style. Maybe using async + trap based effects (from the old big_sync/traps.rs). Part of the issue is we have this monolothic blocks of verbs. Methods should be grouped by impl blocks and have adjectives/adverbs for related families. Also, maybe we can look into tools that make it easy to look at call/symbol graphs? I always thought they were silly but now I'm seeing that that's mainly because I expected to spend a lot of time understanding code instead of quickly reviewing it
- `src/big_hive/document/inputs.rs:164`
  - this is just correctness right? the facade doesn't really expose "your read was cancelled" because the mutex would protect against that?
- `src/big_hive/e2e/fragments.rs:125`
  - hmm, how come this code is e2e only and not in prod? 
- `src/big_hive/keyhive_driver/codec.rs:1`
  - explain the rationale for this module
- `src/big_hive/executor.rs:1`
  - yeah so i'm sorta drowning in the number of abstractions. executor, pump, driver, backend, coodinator. This crate needs a README.md to make sense of it
- `src/big_hive/cipher.rs:1`
  - also, this crate suffers from too much module flatness. for example, modules used by only a single module conceputally or physcially should be submodules.

### #493 · `stack/automata-51-hive-web`

**feat(big_hive): ephemeral topics; OPFS persistence**

- `src/sqlite_rs/lib.rs:1`
  - how well do these feature flags work? do they complicate our matrix CI job? would a sqlite_web_rs/sqlite_native_rs backends improve that
- `src/big_hive_web/main.rs:1`
  - do any of xxx_web crates ship anything? if not, they sound like test fixtures that should be under other crates? in fact...flag any other src/xxx dirs that are fixture like and not actual source.

### #494 · `stack/automata-55-tip-triage`

**feat(big_hive): the write API and facade**

- `Cargo.toml:1`
  - when we merge this stack, let's adopt  ``` [profile.dev] debug = "line-tables-only"  [profile.dev.package."*"] debug = false ```
- `src/big_hive/document/pump.rs:517`
  - not good as I've already said
- `src/big_hive/facade.rs:721`
  - did the old big_Repo have a static bound on the closure? that'd be limiting. We're not even doing async inside of the closure
- `src/big_hive/facade/directory.rs:1`
  - this is nice. we might actually introduce DIDs for documents soon because the PQC sketches for keyhive introduce 2KiB keys for document ids which just won't do in URLs and general references.
- `src/big_hive/facade.rs:1`
  - we gotta figure out the story of adding examples.rs for some of our crates.

### #496 · `stack/automata-59-actor-write-api`

**feat(big_hive): the content path: local fragments, bursts, two-hive content, actors**

- `src/big_hive/keyhive_driver.rs:719`
  - do we have tooling that makes these kinds of renames easier for agents?
- `src/big_hive/document.rs:1`
  - ngl, we probably should introduce the Machine suffix to some of the nouns. That would have made reading big hive so much better.

### #502 · `stack/automata-72-multi-identity`

**feat(big_hive): multi-individual hives**

- `src/keyline_sqlite/lib.rs:1`
  - why the fuck are things moving around? is something wrong with the formatting? or is it because the draft PRs don't have pre-commits? let's fix pre-commit so that doesn't run the clippy and heavy gates but does formatting and other cheap checks

### #504 · `stack/automata-84-causal-decrypt`

**feat(big_hive): test2 parity, lock removal and scopes, causal decrypt and checkpoint**

- `src/big_hive/document.rs:229`
  - it does move the sedimentree heads tho

### #505 · `stack/automata-96-cold-hydration`

**feat(big_hive): watermark, checkpoint machine, cold hydration**

- `src/big_hive/document/inputs.rs:217`
  - under what circumstances does this happen? what's a keyhive move? do we have optimistic writes?
  - remote revocations coming in? so we heal the doc handles? how well does it work? my expectation was that we'd brick the handle and force re-aquiry? mainly, i'm trying to figure out how this would work from the embedders of big hive...would they have to setup retry loops or fancy exception handling whenever using the handles?

### #508 · `stack/automata-104-sim-step1`

**feat(big_hive): simulation step 1**

- review: lgtm. i'd forgotten this existed, how can we intersect this with the stress test? because the latter has been most useful in uncovering bugs but with the stress setup, we can run the stress in a...way that we can replay what happend. or in other words, what's the fidelity delta between the two that stress turned out being more useufl

### #509 · `stack/automata-112-design-docs`

**feat(big_hive): walker kit, pluggable access policy, design docs**

- review: lgtm. let's figure out how we can improve our backcompat story. maybe we can design a testing system that setups a node on a previously published/trunk node and then does migrations and then runs tests to see if things break. how do software that must keep backcompat make it work? there's multiplpe elements. making sure user code and data works as expected and making sure the migration code for internal stuff doesn't break on edge cases and so forth. what I'm getting at is I think we'll have to setup this story in the foundation/bones of the project to improve our velocity after we actually ship 
- `src/big_automata_sqlite/access.rs:133`
  - make this a helper in sqlite_utils_rs ?

### #510 · `stack/automata-118-facade-finish`

**feat(big_hive): declared parts, local trees, group-part worker, StaleWrite retry, object routes, facade finish**

- `src/big_automata/kit/walk/spec/_apalache-out/server/2026-11-29T04-21-19_120446145912116024/run.txt:1`
  - what are these files?

### #517 · `stack/automata-155-facade-revision`

**refactor(big_hive): no inline SQL, browser grant, refused plans with rows, the facade revision**

- `src/big_hive/facade.rs:2102`
  - we're abusing the word `hold` for too many uses. generally, i dislike the trend of short verbs that all the drivers and machines have. let's prefer more CS words/phrases. 
  - like, there's `ready` and then there's `wait_bound` even tho both wait for things

### #464 · `stack/node-115a-automerge-012`

**build(deps): automerge 0.12 and the autosurgeon fork on 0.12, workspace-wide**

- review: this has merge conflicts

### #465 · `stack/node-115-cabinet-docs`

**refactor(big_cabinet): the doc layer on big_hive (WIP)**

- `src/big_cabinet/index/datum_set.rs:258`
  - what's the boot loop still for?

### #471 · `stack/node-123-drawer-types`

**feat(big_cabinet): drawers on Keyline: descriptor types and founding (ADR 073 layers 3-4)**

- review: lgtm. finally, a resasonably sized PR

### #474 · `stack/node-127-drawer-listing`

**feat(big_cabinet): drawer listing worker over the certificate walk (ADR 073 layer 5)**

- review: lgtm but I'm curious if indeed a worker + projection is the best shape for listing. if we were to assume we'd be adding a proper graph database for the keyline graph...first of all, how often do these point queries show up? also, from the queries, how much of the table do they scan? because if the kind of operations we have are better served by live queries on the hive, the projection might be a liablity.

### #476 · `stack/node-129-node-on-hive`

**feat(big_node): boot big_hive and attach over big_hive_iroh (2c steps 1 and 3, WIP)**

- `src/big_cabinet/doc/access.rs:113`
  - okay so i'm seeing this and other Listing::catch_up and how they're used and they seem dubious. Especially the Listing one which is...called on any incoming request's thread?? how does it work concurrently?
- `src/big_cabinet/keyline_drawers/follow.rs:2`
  - pulls it how? this sounds like a dialer's job...opening a big sync session to the group part of the darawer on  the remote. is this module what puppeteers the interest machinery? unreadable doggerel these descriptions  
- `src/big_cabinet/keyline_drawers/host.rs:1`
  - i prefered the file per method approach of the old drawer impl. let's make sure to adopt that to our services, file per related methods like an http handler

### #484 · `stack/node-138-realm-proxies`

**feat(big_cabinet): realm proxy groups and devices on the node (ADR 073 s7)**

- `src/big_cabinet/keyline_drawers/listing.rs:194`
  - uhh, why is big cabinet knowing about blob concerns?? let's audit to check where else we've had this kind of mixing. big blobs should build on big cabinet. i.e. drawers should offer generic faclilities for meta docs and so forth to enable future enhancments the same way blobs are an enhancment on drawers
  - in other words, drawers are the sync and acl unit for content in the system with content being docs, blobs, insert-future-thing. let's make sure this is respected

### #608 · `stack/node-145c-facade-port-asks`

**refactor(big_hive,big_cabinet): one Document machine per document; the welcome proof binds to the device**

- `src/big_hive/hub/driver.rs:1`
  - once again, i'm thinking if the command based sans io thing can be improved by the old big_repo/traps.rs

### #609 · `stack/node-145d-realm-groundwork`

**refactor(big_node): big_node splits into big_node_core, the realm line ports into it, wasm32 groundwork**

- `src/service_port_rs/web.rs:1`
  - where's this baby tested?

### #610 · `stack/node-145e-webnode-wasm`

**feat(big_blobs,big_node_core,big_node_web): big_blobs native split, wasm contracts, the browser node**

- `src/big_blobs/encrypt/serve.rs:1`
  - how performant is our encryption in the browser? are we doing it in wasm? if so, with xpolychacha be better? does the encryption envelope allow other schemes?
  - how's our testing story for encryption especially amontst the changes?

### #532 · `stack/node-145-converge`

**feat(big_automata_sqlite,big_hive): part-store namespaces, local-only heads/access handles and the convergence's tail fixes**

- `src/proptest-regressions/keyhive_driver/tests/generative.txt:1`
  - more gone stuff?
- `src/big_automata_rpc_core/namespace.rs:22`
  - so this ensures that the payloads are lexicon values yes? because otherwise, using an NSID just for an id would be misleading
Conversation:
- review: Re-cut by the PR marshal. This PR used to carry the whole convergence (#464's base .. `d13c7c7ed`): 155 commits, 634 files, including content from a dozen sibling branches that were never linearised into the stack.  It is now the last of seven layers, all cut at commits that already exist on `stack/node-145-converge`'s first-parent chain — nothing was rewritten, so the branch tip is still `d13c7c7ed` and the tree is unchanged. Its base moves to #611; the six layers below are #606 (doc founding), #607 (node-143, cabinet on wasm32), #608 (one Document machine per document), #609 (b2-groundwork: big_node_core split, wasm32 groundwork), #610 (node-144: browser node) and #611 (node-136: nodule e2e ports).  What remains here is the tail: the part-store namespace merges (`3876495f7`, `cdff8e101`, `518d9b592`) and four fix-ups — 17 commits, 210 files, +4897/−1742. Of those, 7 are new to review; the other 10 were lgtm'd inside #522.

### #536 · `stack/node-148-webnode-executor`

**feat(big_node_web): run Wasm nodules in the browser worker**

- `src/big_nodule_blobs/lib.rs:63`
  - let's make sure to discuss the lifecycle of incoming carts and how they're verified

### #538 · `stack/node-150-drawer-invites`

**feat(big_cabinet,big_hive,big_node): keyhive-native drawer invites (ADR 077)**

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

Conversation:
- review: Closed by the PR marshal. This branch is not in stack 166; its commits already land with the stack (carried by a stack layer), so the PR is redundant. The branch is kept and the diff stays reviewable here.

### #541 · `review/mirror-pr-341-peer-sync` → base `review/mirror-pr-341-base` (closed 2026-12-18T15:15:15Z)

**feat(big_automata): per-peer sync machine (review mirror of #341)**

- review: lgtm, would have appreaciated the clarity of what's in here when reviewing the other PRs
- `src/big_automata/scaling.rs:1`
  - this should maybe be in a utils.rs file with other small things?
Conversation:
- review: Closed by the PR marshal. This branch is not in stack 166; its commits already land with the stack (carried by a stack layer), so the PR is redundant. The branch is kept and the diff stays reviewable here.

### #341 · `stack/automata-18-peer` → base `stack/automata-17-part-lifecycle` (closed 2026-12-18T16:23:15Z)

**feat(big_automata): per-peer sync machine (PeerSync), replay lanes, module structure**

- review: wip
- `src/service_client_native_rs/xrpc.rs:1`
  - this feature flag seems misnamed, os-tcp might be a better name
- `src/big_automata/benches/instr.rs:1`
  - so this crate is a text fixture yes? maybe it should be a subdir or dev-dep of big_automata? bit misleading here
- `src/big_automata_iroh/client.rs:1`
  - this violates the big_xxx_core pattern that we have because typed clients must now depend on the whole big_automata_iroh crate to get the types. create big_automata_rpc_core to contain the service core protocols and then this one be called _rpc instead of iroh (it's not iroh specific right, adding more transports to the service_utils_rs gives it that transport right? is there anything iroh specific about the big_automata service? also, our service approach might have been a bit fucked. check how the big_xxx crates are composed into a single router by the big_node or whatever. we must have all of these services on a single node being offered nicely on a single router and stuff. if the service_utils_rs code doesn't facilliate this, let's discuss 
- `src/big_automata/benches/wall.rs:18`
  - steelman why you chose divan over criterion
- `src/big_automata/driver/facts.rs:1`
  - this is nice
- `src/big_automata/driver/tests/mutual.rs:1`
  - so these law systems, is it reusable so that sync backend implementors can plug their impl in it (along with some form of fixture generator/helpers) and then assure that their implementation respects the law. or maybe this is enabled by other suite?
Conversation:
- review: Closed by the PR marshal while re-cutting stack 166 for the landing at #538.  This branch is a dead end: 0 of its 222 commits over `main` are in the landing history of #538's head. Stack 166 linked it between #329 and #359, but #359's head descends from #329's head directly, not from this one — the work this branch carried was rebuilt inside #359's branch (216 of the 222 commits match a commit in the landing tree by subject). The review record for that tree is #540 (identical tree, lgtm 2026-12-10).  Branch kept; the diff stays reviewable here.

### #522 · `stack/automata-167-facade-port-asks` → base `stack/automata-168-reconcile` (closed 2026-12-18T16:23:18Z)

**feat(big_hive): facade port asks, certificate reads, group reservations, one endpoint per node, census, founder claims, build and nix fixes**

- `src/proptest-regressions/hub/sim/cases.txt:1`
  - why is this PR removing all the proptest regressions?
Conversation:
- review: Closed by the PR marshal while re-cutting stack 166.  #464's head does not descend from this PR's head: its recorded base commit `c5c182d34` predates the commits automata-167 moved after #464 was branched. Keeping both in one landing chain would have re-applied this PR's changes inside #464's squash, so the link is cut and #464 is re-pointed at #521 (`stack/automata-168-reconcile`).  Nothing is lost. All 67 commits of this PR's layer land with the stack: 12 inside #464's new layer, 4 in #476, 10 in #484, 26 in the new node-145b layer, 3 in node-145c, 10 in the node-145 tail (#532 after the cut) and 2 in #536. Your lgtm here is the review record for them, so they are not on the must-review list.  Branch kept; the diff stays reviewable here.

### #459 · `stack/node-113-drawer-scenarios` → base `stack/automata-159-closure-filter` (closed 2026-12-18T15:15:32Z)

**test(drawer_scenarios): the drawer design (ADR 073) pinned on Keyline's evaluator**

Conversation:
- review: Closed by the PR marshal. This branch is not in stack 166 and its commits are NOT all in the stack's history; the missing work is tracked for a completeness layer before stack 166 lands. The branch is kept and the diff stays reviewable here.

### #539 · `review/mirror-pr-459-drawer-scenarios` → base `review/mirror-pr-459-base` (closed 2026-12-18T15:15:53Z)

**test(drawer_scenarios): pin the drawer design on Keyline (review mirror of #459)**

Conversation:
- review: Closed by the PR marshal. This branch is not in stack 166 and its commits are NOT all in the stack's history; the missing work is tracked for a completeness layer before stack 166 lands. The branch is kept and the diff stays reviewable here.

## 5. What did not land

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
