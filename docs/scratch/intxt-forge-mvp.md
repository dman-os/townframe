# intxt on a phone: read open PRs, then put them in context

Status: Product direction and proposed cross-lane MVP. For discussion, not an ADR, a frozen API or commitments by other lanes.
Owner: intxt (product and forge integration); coordination requested with claytxt (MVP marshal), automata and nodules.
Updated: 2026-12-14
Scope: The first useful intxt application in daytxt_web, the forge reads it needs, and how a reader becomes an author without importing a repository.

**The test:** On my phone, I open intxt in Daytxt, find a real open Townframe PR, read the commits and a file diff, and see the new revision after someone pushes. Nobody had to record the work, install a hook, edit the PR description or create an intxt for me. I can then put that PR and a related change in another repository into an ordered intxt and share that context.

**Direction from the operator:** Build one intxt application incrementally. Browsing a PR does not create an intxt. Keep forge access separate from the UI. Start with GitHub, but let the data name a PR or merge request on a particular forge instance. Don't resurrect the full web viewer or split the app into replaceable micros first.

**First decision for the lanes:** Can one authorized, read-only forge operation run from a sandboxed JS component on a webnode and return real patch text to an ordinary intxt micro? The library and diff renderer have promising, separate proofs. The browser node currently refuses external HTTP. Resolve that path before building an inbox around an assumed data source.

## What we need from each other

Proposed division of work. Please respond with the smallest existing path, missing contract or blocking decision, and the branch on which we can test it. These are not requests to finish four platform roadmaps.

| Lane | Question for the first integration | Evidence to bring back |
|---|---|---|
| **intxt** | Which reads and data actually make one of our PRs reviewable? | Supply a real PR and expected revision, commit and hunk; exercise the pinned `forges` provider; own the application, association vocabulary, partial results and phone dogfood. |
| **automata** | Can the JS guest work run a headless TypeScript dependency with async calls and an injected HTTP adapter, as well as an ordinary presentation? Which of those paths is usable first? | Run `forges/github` plus `forges/web` in the intended sandbox. Identify the minimum missing JS globals, async lifecycle or component imports. Distinguish a harness result from the shipping runtime. No DOM or editor needed for this probe. |
| **nodules** | How can a forge nodule on the browser node make a narrowly authorized HTTPS read? How does a caller get permission to use that operation, and where can a user's forge authorization live? | Demonstrate an allowed request and refusal without the grant, then withdrawal. Identify browser policy, CORS, response limits and the private-repository path. Confirm schema admission and scoped Cabinet reads for the later association. |
| **claytxt** | Which integration and submission base should we use? How do we bundle a second real cartridge, expose consent, mount one root and feed a real patch into Pierre? | A normal shell launch, scoped method and drawer handles, a decision on the network consent surface with nodules, and a supported diff presentation path. Keep the existing multi-origin Drawers canary. No new slot or inspector contract required. |

## Why change the order?

The [MVP ledger](intxt-mvp-ledger.md) records the recovery on the drawer/webnode base. At `42040efeb` we have native record installation, creation, discovery and reopening, consented Git and ACP recording, retrospective selection, a clean external Git range, a pinned result and optional conservative branch continuation. The targeted 98-test run and runbook dogfood prove a **one-node** round trip. They don't deliver a diff to a phone. Our open PRs already exist. We can read them and put related changes from different repositories together whether or not anyone recorded the work.

The [composition discussion](intxt-context-and-composition.md#delivery-cuts-and-unresolved-decisions) already allows handoff and browser review to proceed independently. This proposal brings browser reading forward and narrows its first source to work the forge already serves. It moves the D98/D99 forge work earlier than the December ledger's first cut. It does **not** claim to complete native-to-web attachment delivery, independent agent handoff or correction of previously shared history.

## One application, two responsibilities

```text
daytxt_web shell
  └─ intxt cartridge: one root micro, initially browse → open → read changes
       ├─ typed forge reads through dispatch → forges cartridge / nodule → forge API
       └─ intxt records and operations → Cabinet → authorized drawer contents
```

The intxt micro owns the experience. Start with a real PR, then grow navigation and visuals with the operator from actual use. Commits, files, future sessions and guides can be ordinary internal components. Reuse the current product vocabulary and native work. A record-only install is not yet a runnable web application.

The proposed **forges cartridge** provides a service, not a second UI. Other applications and agents can use the same typed reads without opening intxt. Start with one provider and a few read operations, not a universal forge API or a generic URL proxy. The forge service need not read any intxt drawer. The intxt UI needs neither arbitrary network access nor a forge token. The library, runtime and package boundary can evolve without changing what an authored reference means.

Target editable JS/TS with pinned dependencies for ordinary application code. QuickJS-in-Wasm is the baseline under investigation, not a shipped ABI. Keep existing Rust components where useful, particularly the measured Pierre path. A JS root consuming a particular Rust presentation still needs an integration proof. Do not execute cartridge code in the host JS realm to get browser APIs.

## What persists, and what doesn't

**Browse:** The open-PR list is a query against a forge. Looking at a PR creates no intxt, Cabinet copy of the PR, Git pack or reciprocal link on GitHub. A local cache, if needed, is not shared evidence. The reader can use this part without joining an intxt drawer.

**Compose:** On explicit selection, author a typed forge-change association at a stable address. The existing [Body](../../src/intxt_core/generic.rs) orders references to those datums. A minimal intxt could be just a title and two entries. For example, in human notation, not a wire format:

```text
Web Components
  1. → Dioxus PR providing the mount lifecycle       (cite the reviewed revision)
  2. → Townframe PR using it in the shell             (follow the PR)
```

A PR can occur in several intxts, and an intxt can cross repositories and forges. No mandatory task, capture record or one-to-one wrapper. Later a guide, selected session or cited result can sit alongside those entries. Body order is reading order, not a screen layout.

| Question from the composition discussion | Answer for this MVP |
|---|---|
| What does it name? | Forge, instance, repository identity (prefer a forge-native ID where available, with a path as locator), change kind and number. Keep a renamed repo distinct from a new repo at the old path. |
| What travels? | The authored association and context, not a mirror of the forge, its history, the user's credential or private capture. Even the name of a private PR can be sensitive; show what selection shares. |
| Who may read it? | Cabinet governs the association. Each reader independently needs access to the forge content. Neither a link nor a PR description grants access, attests identity or authorizes a request. |
| What is fetched now? | Page the list, resolve the selected change, load changes on demand, fetch full file contents only for requested context. Distinguish unavailable external content from a Cabinet document still arriving. |
| What changes over time? | A fixed citation records the comparison reviewed, including base/head and comparison semantics. Following explicitly asks for the current PR on refresh. Neither subscribes a checkout, posts a comment nor guarantees a force-pushed revision survives. |

Keep fixed citations the default for authored selections. A live inbox can still show the latest PR. A [DatumPin on a Cabinet record](../../src/intxt_core/work/entry.rs) is not a pin on external Git objects. The existing [GithubPull](../../src/intxt_core/work/github.rs) is an imported snapshot, and `GithubPullEntry` points to one. Don't require that snapshot to express a link. Exact Lexicon, locator resolution and revision encoding remain intxt design work.

This uses only **context/entry points** and **semantic structure** from the [seven families](intxt-context-and-composition.md#seven-families-of-assertions-two-needed-first). A self-contained root is legitimate. Participation, recommendations, layout contributions, settings and activation intent aren't prerequisites. Malleable swarmtxt can exercise those later without making the stored work depend on a particular app.

## Getting the bytes

[Daniel Roe's `forges`](https://github.com/danielroe/forges) is a TypeScript client, not a protocol. The old `origin/spike/forge-probe` (`7e06f6cc9`) ran 0.4.1 under jco/StarlingMonkey and Wasmtime: anonymous and authenticated GitHub thread reads and anonymous Codeberg reads. The component was about 16 MB, mostly runtime. That was **not** QuickJS, browser egress or a PR diff test. Start from provider subpaths; the root import previously hit a bundler cycle. The provider accepts an injected fetch implementation; test it against mediated HTTP rather than assuming a browser global.

For GitHub, try `threads.list` / `threads.get`, then `threads.commits` and `threads.files`. The latter carries per-file patches **where returned**. Check pagination, omitted hunks, binary changes, size limits and throttling. Compare one real result against the forge. Don't combine pages from different revisions: resolve a comparison, prefer revision-addressed reads, and recheck moving PR results before presenting them together. If the PR moved, offer refresh rather than silently relabeling old bytes. A missing patch is not an unchanged file.

Use `contents.compare` or a forge-specific unified diff where appropriate, and `contents.getFile` at the right revision for context. Preserve the forge's PR comparison semantics, particularly when the base branch advances. Verify body limits before assuming end-to-end streaming. Mark gaps and link to the forge when coverage is incomplete. No automatic shallow clone. The earlier D98 gitoxide experiment fetched a blobless shallow history and selected blobs over `wasi:http` by SHA; revisit only for a demonstrated gap. Linux-in-Wasm is not a prerequisite and would not provide network authority.

### The browser boundary is the first unknown

At the current base and Clay's `3a079b8c9`, the [browser network client](../../src/big_nodule_rt/net.rs#L349) refuses every `#net` destination. [Web Settings](../../src/daytxt_web/access.rs#L184) handles per-drawer and method grants but cannot grant `#net`. A working native call, JS `fetch` in a scratch page or a successful Lab mount doesn't settle either issue.

Start with an anonymous public read to isolate runtime and transport. For actual use, establish whether our target repositories require authentication and test the user's own authorized access. Keep credentials local to the user's node, out of shared records, guest configuration, logs and the intxt micro. Sign in to the forge, not to intxt. A private response must not become available to everyone who can call the service. Confirm how provider/account, repository, caller and permitted operations are scoped, and how denial and withdrawal surface. Browser CORS and sign-in feasibility are questions to test, not reasons to assume a proxy.

If webnode egress isn't viable in time, bring back the exact missing capability and compare a separately authorized native forge reader with explicitly supplied revision snapshots. Either adds availability or distribution work. Neither is the agreed default, and neither warrants bypassing the sandbox or granting every drawer.

## Proposed delivery and acceptance

0. **Prove one read.** One real open PR → correct metadata, commit and patch hunk through the intended sandbox and authorized service. Name each host tested and any missing step. Keep this separate from UI design.
1. **Browse.** Launch intxt from the actual webnode shell on a phone. Find and open the PR without a pre-existing intxt, capture setup, operator bridge or Lab steward grant. Check empty, denied and unavailable states separately.
2. **Read changes.** Inspect the commit list and a readable unified diff. Navigate a large change, go back, reload, then refresh after a push. Verify the revision and hunk, and that a missing patch doesn't break the rest. This is the first daily-use milestone.
3. **Compose.** Select and order two real changes, save the intxt and reopen on a second authorized node. Verify the fixed versus following behavior after a push. A reader without forge access can still read the shared context but not private forge contents. The unrelated session remains inaccessible. No forge write is required.

Stop there for this MVP. Add selected sessions, guides, discussions and other evidence based on use. Don't gate it on more recording, an agent messaging protocol, provider substitution, temporary acquisition, standalone SSR, editor work or a redaction demonstration. Existing privacy constraints still apply; delisting isn't withdrawal and nothing here recalls delivered plaintext.

## Evidence and recovery pointers

- **intxt:** [December ledger](intxt-mvp-ledger.md) and [composition discussion](intxt-context-and-composition.md). For November D80–D99 and the credential/link proposal, see `8e6700d2:docs/scratch/intxt-ledger.md` and `8e6700d2:docs/scratch/intxt-forge-identity.md`. The old `e72467dd` importer, review model and manifest are references, not today's access protocol. Don't restore configured `doc_cap` / `blob_cap` values.
- **claytxt:** Shared base `54436865d`. `0849de955:docs/scratch/clay-pr-ledger.md` records local live-mount acceptance, a sandboxed 3,000-line Pierre diff and three-origin notes. `3a079b8c9` adds public-parts work. Those review refs aren't a selected integration base or mobile sign-off.
- **automata:** `townframe-automata/docs/scratch/clay-js-runtime-ledger.md` (2026-12-13, sibling checkout), especially operator decisions and Evidence 5. Upstream Pierre scrolled in QuickJS via a diagnostic DOM bridge; first rows took 1,343 ms versus 94 ms for the Rust comparison on that fixture. Neither a production Clay transport result nor a phone measurement. A large real PR is a useful shared workload, not a reason to repeat the engine study.
