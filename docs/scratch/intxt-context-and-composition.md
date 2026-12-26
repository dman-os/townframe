# Opening an intxt: work, context and applications

Status: Agreed direction, not an ADR. We agreed on the seven conceptual families, scoped assertions, a polymorphic Body and the six delivery cuts. Wire formats, physical placement, cartridge changes and the experiments below remain open.
Owner: intxt, with claytxt (MVP integration and Clay) and nodules (Cabinet and node contracts).
Updated: 2026-12-14
Scope: Use an agent handoff and a live review to decide what a drawer must say about itself, what applications can contribute, and what a recipient controls.

Read alongside the [MVP ledger](intxt-mvp-ledger.md), especially D102–D111. This note collects the subsequent discussion; it does not replace those decisions. Code observations are at `342c6a545`; recorder/CLI observations were taken at `a860ece34`, and that work is replayed linearly on this branch. Earlier design references use the November tree at `e72467dd`, not the current ADRs with the same numbers.

## The product test

An agent on a laptop asks a peer on mothership-alpha to investigate a failing test. It cites a run, the revision tested and a previous decision. The peer comes online later, reads the evidence, replies with a diagnosis and contributes a trace. Either party can assemble an intxt, or they can work in one already open. A reviewer opens it on a fresh webnode, reads a guide, inspects the actual change, sees a new revision after reconnecting and comments on the original. The private session next door never travels. The peer can do its part without running Daytxt.

Use the same trace three ways: a compact result in the conversation, an interactive comparison in the investigation, and a record opened directly. Replacing the comparison must not change the trace, the message, or the target of a comment. This example should drive the design before a PR export, a general app platform or an ADE does.

## Direction from the discussion

- **Work precedes composition.** Capture begins in explicitly enabled locations before an intxt or any other work organization exists. The product must remain usable with little attention, information or context: record now, find and select later, then title, group and reorder when useful. Association gives the selected material a stable entry; it does not retrospectively require a task to have existed. An intxt gives that composition an identity, an arrangement and a distribution context. It can be a shared place to work, but it need not exist when the work is done. The same evidence can inform several intxts. An intxt has a root drawer, not exclusive ownership of everything it discusses.
- **Swarmtxt serves agents as participants.** Think independent nodes communicating peer to peer over iroh, including offline handoffs, not just agents controlled by one operator's server. A relay can aid availability. A participant, a DID, an attested writer, a drawer realm proxy, a node and a harness session are different things. Link identities deliberately. A claimed author never confers authority.
- **A worktree is an observation unit.** It gives one recorder a useful sequence of local changes. It is not the boundary of a task, a participant, a session or an audience. A workspace can name several roots, including non-Git directories. Resolve `../keyhive` locally; do not give that path portable identity or infer consent by walking siblings. Keep Git-specific records in their vocabulary. A future Townframe VCS need not pretend to be Git.
- **Leave durable Git content in Git.** Identify the intended repository and revision; assume a reader may need independent repository access. Preserve otherwise losable intermediate states and rewritten objects when the experience promises them. A digest alone does not deliver the bytes. Distinguish external prerequisites from an included object that has not arrived.
- **Information outlives applications.** A datum can be addressed, indexed within authority, read by software and reused without executing its producer. An application may program an experience around it. The author can recommend, not compel, the reader's implementation. Opening an unfamiliar context should not entail a permanent install or changing other contexts.
- **Malleability is available, not compulsory.** A root can be self-contained. A cooperative root can expose its own collections, slots, actions and configuration. Intxt and the shell can establish useful conventions without turning their vocabulary into the universal grammar of Cabinet. Chat, media or a future host may choose differently.

### What goes into the system

| How it came to exist | Example | What to preserve |
|---|---|---|
| Observed | Filesystem edit, ref move, harness transcript, receipt of a message | Source, local sequence, evidence for a cause, uncertainty when attribution is ambiguous |
| Authored | Request, reply, decision, guide, annotation | Addressable contribution, author attribution, intended audience, targets and replies |
| Derived | Diff, summary, analysis of a run | Inputs and their versions; whether the result is reproducible or needs to travel |
| Compositional | Selection, reading order, comparison of two results, preferred experience | Whose arrangement it is, what it references and whether it follows change |

These are ways to reason about records, not four mandatory document types. A task result can be evidence in its own right. A review comment can address an existing intxt or a revision independently. A harness observing a sent message does not become the authoritative store for the message. An inbox can be a participant's view of addressed contributions plus private attention state. Delivery, thread identity and acknowledgement still need an actual protocol; a query alone does not deliver a message. Try shared communication and annotation vocabularies before making an intxt-only chat system.

Split physical documents when audience, writer, history, withdrawal, growth or loading requirements differ. A selector into a document is **not** a selective grant over its history. A whole session, worktree log or conversation can contain unrelated material. Use a separately supplied, deliberately limited record when the requested selection is narrower. Do not confuse hiding a field in a viewer with restricting access.

### Four independent questions about a link

1. **What does it name?** A datum, a version pin or a location within it. A reference can point outside the collection. The target's type interprets the selector.
2. **What does the producer undertake to supply?** An intxt's entries describe the work; Cabinet collection membership and included drawers determine what travels through that collection. Distribution may also include supporting material. Do not walk every link or backlink to compute a grant or a sync group.
3. **Who may read or change it?** A root reader need not be a session reader. An external reference, locator or application hint is not an invitation. Even revealing that a target exists needs consideration. Originals stay outside the intxt's ownership; delisting alone is not revocation.
4. **What must be fetched here, now?** Identifying the context, opening its first subject, interacting with a layer and mirroring the collection are distinct demands. Efficient group sync and cheap partial opening must coexist below the product API.

A fifth choice belongs to the **relationship over time**: cite a specific exchange, follow the evolving thread, or establish a new discussion for this review. A live reference does not by itself authorize publishing subsequent messages. Pinning a target does not remove other history from its document. Expose the difference at association time, not as an inference from the current checkout.

## Seven families of assertions, two needed first

A **family** groups assertions that change for the same reason. It is not a commitment to a new tag, file, drawer or cartridge. In particular, only the first two describe what to open and what it means. The examples below are roles for data, not wire names.

| # | Family | The question it answers | Intxt example | First consumer |
|---|---|---|---|---|
| 1 | Context and entry points | What is this place, and where can I start? | Small reader-visible summary, intxt marker, canonical index reference; optional named starting points in a mixed drawer | Drawer browser or agent, before application activation |
| 2 | Semantic structure | Which subjects matter, and how are they related? | `Body.order`, entries, guide, change set, cited result versus followed thread | Intxt reader, search or agent, without UI code |
| 3 | Participation | What can a participant do here? | This discussion accepts replies targeting revisions; a future pool offers a claim operation | Compatible client, including headless software |
| 4 | Recommendations and sources | What could help with this subject or interaction, and where might I get it? | Optional intxt root provider or trace explorer; cartridge drawer reference and locator hints | Host choosing candidates, not granting access |
| 5 | Composition | How should these contributions fit together here? | Guide first; contribute a comparison to the review's artifact collection with two inputs | Selected root or another consumer of that composition vocabulary |
| 6 | Configuration | Which settings apply to this use? | Collapse tool details here; use this time range for one comparison | The named contract or provider, subject to local preferences |
| 7 | Activation intent | When is the functionality wanted, and for how long? | Offer on expansion, follow while this review is open, or explicitly opt into continuing work | Host and existing lifecycle machinery, never an instruction to grant or start by fiat |

**Why seven?** A discussion may accept replies with no recommended client (3 vs 4). The same viewer may appear twice with different inputs (5) and settings (6). A panel and a background service may use the same settings but have very different lifetimes (7). A thousand-item guide can change without making discovery expensive (1 vs 2). If activation follows ordinary demand, **do not persist a seventh record**. Equally, the presence of a known datum may suffice for choosing a provider with no recommendation. Never require seven lookups.

**What is not another family:** Cabinet already owns authority, listing and replication. The cartridge manifest already declares what code offers and needs. Local routes, consent, effective settings, leases and running instances are decisions or runtime facts. They are not claims an incoming drawer can make about the recipient. Work, message and annotation datums are the subjects of this vocabulary, not bootstrap metadata.

### A well-known Body, not a universal Layer

Agree on how to name significant subjects in order, not on a common shape for those subjects. A `Body` can be a drawer's entry point or a document's body. It can point directly to an intxt, a guide, an investigation, a discussion **or another Body**, including that drawer's or document's `main`. The tag in each reference tells a reader which vocabulary to try. The domain defines what the target means. No mandatory `Layer` type, `context/intxt` wrapper or one-drawer-per-subject rule. Order expresses a relationship in the work, not a screen layout, sync instruction or request to run code. Nesting a Body does not include the referenced drawer's collection, grant access to it or activate an application.

Try a generic title, optional description and `Body` of typed references for the reader-visible introduction. A mixed drawer can introduce several subjects; a drawer without a prescribed start can open in a generic browser. Keep the introduction short and the detailed order in the content. For example, in human notation, not a proposed serialization:

```text
drawer R, reader-only introduction
    title: Cabinet replay investigation
    description: What happened after a lost reply?
    Body: [→ I:intxt/main, → G:guide/main]

owned index document I
    intxt/main
    Body: [→ investigation L, → discussion D]

investigation L → comparison C of runs A and B
message M       → cites run B at the revision discussed
```

The [current index](../../src/intxt_core/generic.rs) already has an intxt marker, a title with optional description and `Body.order: Vec<DatumReference>`. Title and Body are intxt-specific today. Reuse this index for the first round trip. A shared vocabulary, where it lives and whether description is a separate datum are design questions, not prerequisites for association.

### Attach an assertion to a use, not just to a type

**Where an assertion applies is independent of where it is stored.** A declaration can concern a drawer, a type within it, a document, a datum or just one occurrence of a reference. It might live beside the subject, in reader-only drawer metadata, in a guide or in private preferences. Two uses of the same run can differ without splitting the drawer, copying the run or adding an application field to it. Split distribution when the audience changes, not just because the presentation does.

```text
recommendation for R, when opening it      → intxt review provider from drawer P
composition for L, comparison position     → present C using a comparison contract
configuration for that use of C            → start at the divergence, show both peers
recommendation for M's citation of B       → compact summary, no interactive viewer required
```

If the same target occurs twice, give the meaningful use its own addressable entry rather than relying on a mutable list position. Reordering a guide must not move a preference to a different result. Opening B directly must not silently import configuration from every drawer containing B. A reader can intentionally open it *via* R. Do not discover settings by scanning every inbound reference; start with declarations reachable in the chosen context. Local overrides do not require writing the author's documents.

Recommendations are optional, typed and inspectable before activation. Try a deliberate local choice first, then compatible suggestions for the specific use and context, then local defaults or the generic browser. Do not silently resolve equal candidates by installation order. Incompatibility, missing code or denied permission should leave the subject usable to the extent supported. A new provider must satisfy the contract and get its own consent; don't feed it another provider's private settings. A comment remains about the data, not the original widget.

## Opening without an installation ritual or a full mirror

The [current reader](../../src/intxt_core/client.rs) polls the marker, checks the current listed/owned candidates and reads marker, title and body. It does not follow child drawers. A narrow query over a local index **does not prove** a cold peer obtained that index cheaply. The [drawer follower](../../src/big_cabinet/keyline_drawers/follow.rs) maintains interests from listings. Do not promise bounded network transfer from the size of a `ReadDatums` response.

Proposed contract to discuss with nodules: an authorized recipient can locate a small, endorsed description from a drawer reference without first enumerating or acquiring its contents. Keep summaries and entry points bounded independently of body length, operation count and blob size. Measure bytes and documents acquired on a cold peer, including background work, before and after expanding one layer. Do not replace an unbounded listing with an unbounded metadata document or its entire edit history. A generic drawer need not designate a home. Distinguish no authored home from unresolved, ambiguous, not yet admitted, denied and access ended.

Use reader-only sensitive metadata where available. The [grouped layout](../../src/big_cabinet_core/drawer.rs) has a sensitive root whose contents are withheld from relays. On this checkout the [Keyline role](../../src/big_cabinet_core/drawer/node.rs) is reserved, not minted at founding. Confirm the active implementation, read/write authority, discovery and transfer guarantees with nodules. Manager-only metadata is not a substitute. Until then keep the existing owned content index; **do not** move private markers, application names, participants or titles onto a relay-readable descriptor. An arbitrary contributor's hint cannot elect the canonical root.

A fresh client needs a small common way to recognize an entry point and obtain further descriptions **before** loading the application they describe. It need not understand every domain vocabulary. An agent may stop after reading the known records. A generic client can expose accessible structure and unresolved targets. Unknown values must survive round trips; carrying a value does not mean validating, executing or editing it. Acquiring admitted record definitions and running executable contributions are separate operations. No required global registry: an application source can itself be another drawer, with optional anchors at a peer or well-known relay. Resolve through existing authorized routes. Opening a document does not implicitly join all referenced drawers.

## Where an app ends and a manifest begins

Use **application** for the experience or function a participant recognizes, not a new packaging unit. An intxt review can compose several micros, nodule calls and records from different cartridges. A cartridge is a versioned distribution unit. A micro is a lifecycle-managed interactive contribution, not necessarily a web page. A nodule can offer typed operations without a live frontend. A context supplies subjects, recommendations and settings; it isn't an origin granting ambient authority.

- **Clay is not the DOM.** Collections, lazy endpoints, activation and lifetime are useful independently of a browser. Web components are one presentation vocabulary. A non-DOM micro can still be interactive and long-lived. Separately, the [old stateless view](../../src/daybook_types/view.rs) was a small validated IR, not a frontend instance. [ADR 027](../adrs/2026-11-05-cartridges-nodules-and-operation-contracts.md) keeps typed results usable without presentation and allows a stateless nodule presenter. Neither model should be required for the other.
- **Root first, then local conventions.** Daytxt supplies its root contract. A compatible selected root can define its own slots, chrome, collections and lazy components. Intxt can popularize a reusable vocabulary without requiring every root to use it. A generic browser and an escape to the underlying data remain available; a specialized review queue is an optional contribution, not the only way to find an intxt. A future host can implement an older host contract without changing the information model.
- **Reuse activation rather than running a planner per document.** Preview static candidates, resolve the root, acquire what is needed, then let normal demand activate subordinate contributions. A provider's availability, activation, mount and authorized operation are distinct. Ending the context releases its demands, not another context's. Opening a pool description does not enroll a worker. Persistent participation needs a separate local decision.

### What to reuse, what to keep contextual

| Existing owner | Facts it owns | What content may say instead |
|---|---|---|
| Cartridge and schema admission | Publisher, revision, artifacts, vendored Lexicons and record sidecars | Suggested source drawer, not an alternative definition of the package |
| Micro or nodule manifest | Provided endpoint contracts, requests, configuration contracts, contribution possibilities, activation defaults | Which subject or use would benefit from a compatible contribution |
| Root and participating vocabularies | Meaning of slots, collection rows, actions, inputs and supported settings | An arrangement of those inputs and optional settings, using those vocabularies |
| Host, operator and Cabinet | Actual route, enabled provider, compatible runtime, granted handles, duration and resource limits | A preference or request, never a route, credential or live component handle |

[ADR 028 §4](../adrs/2026-11-04-cartridge-identity-naming-and-dependencies.md) separates carrying a contract's shape from finding a supplier. A consumer carries the Lexicons it depends on, with storage sidecars for records it holds. A dependency names a contract and required revision, not a provider version. A cartridge delivery hint is not a binding. The host ABI is a separate constraint. A concrete application recommendation is therefore compatible with substitution **if removing it leaves the required contract intelligible**. A shape alone doesn't define behavior: e.g. what a comparison considers the base, and how a selected revision is returned, belong in the contract's semantics and examples.

The [micro manifest](../../src/clay_mdk/manifest.rs) separates requests, endpoints, collections, contributions and configuration. Align contextual records with these concepts, not a second copy of the manifest. [ADR 050](../adrs/2026-11-18-cartridge-surfaces-and-the-micro-manifest.md) distinguishes choosing a required supplier from enumerating many contributions. A toolbar row with a callback is not a global method route. The [current resolver](../../src/daytxt_core/requirements.rs) intentionally leaves several matching installed suppliers unresolved. Don't change global dependency resolution just to implement a viewer picker.

### Cartridges remain, above the general model

Cartridges still have a job. A permanently installed application that persistently modifies its host—the browser-extension/Chrome case—needs publisher and version identity, artifacts, permission declarations and an installation lifecycle. That is a deliberate commitment by the operator, not the unavoidable consequence of opening some information. Build it on the general descriptions and composition mechanisms rather than making every contextual contribution use that commitment.

The [registry](../../src/big_cartridges/lib.rs) already uses a drawer. The open question is **how to split the manifest**, not whether cartridges must exist. The [Cartridge datum](../../src/big_cartridges_core/lib.rs) combines identity, version, descriptive material, delivery hints, Lexicons, sidecars, components, permission requests, settings contracts and micro/nodule declarations. Its revision is a content hash. Keep the release's verifiable commitment to exact artifacts, schemas, provider declarations and requested permissions. Let ordinary datums describe, recommend and compose the experience independently. A curator can recommend a release, not rewrite what it asks for; a reader can replace that recommendation without republishing the release.

Test the boundary on a trace comparison. Can the substitute **read the data**, **perform the interaction** (same base and selection semantics), **fit the composition** (the root's input and result contracts) and **run here** (host ABI and available runtime)? Check consent separately. A provider that can read a trace but cannot return a selection may still open it directly. It cannot silently take the comparison slot. Change the recommended viewer without changing a release; change a viewer's permission request without changing the investigation. The latter must be distinguishable as a different release and subject to fresh authorization.

### Contextual application security: later, but explicit

The drawer being opened is the contextual application's initial **security domain**. That is more than a presentation scope: code recommended by content must not thereby acquire ambient node or Cabinet authority. Deny arbitrary fetch/`#net` by default. Access to the drawer's information still goes through declared, authorized contracts rather than an unrestricted "read the drawer" escape hatch.

An application may ask for more, as web applications ask for camera or microphone access. Additional drawers, other node operations and outbound network destinations need explicit contract and prompt designs; a reference, a Body or a provider recommendation grants none of them. Remember a node's decision for **this application in this drawer**, not for a class of drawers. Define whether permission decisions bind to the provider's exact release, how upgrades and changed requests re-prompt, and what closing the context revokes. A permanent cartridge installation is a different decision from contextual consent.

**Pressure test for Clay:** open two drawers with the same root implementation but different preferred comparison providers, settings and access. Changing or closing A must not change B or leak either's data. ADR 050 describes authority shared across mounts of an incarnation. A mount is not automatically an isolation boundary. Verify which registration scopes, bindings and instances can be reused; separate authority where necessary. Cache artifacts independently of grants and live state. Denied optional code must leave the underlying records readable; no contextual application is needed for the first three delivery cuts.

Reusable read-only base documents, pinned recommendations, independent branches and private overrides have different update semantics. Sharing a base need not grant its recipients write access. It can correlate drawers to observers; branching does not by itself prove unlinkability. Avoid universal inheritance rules. A local provider choice may overlay a recommendation; replacing an authored narrative is a different edit. The ability to save and share a customized composition should not imply sharing private routes or consent.

## Delivery cuts and unresolved decisions

The sequence below records the December 13 agreement; the demonstrations are proposed acceptance tests. Use real work at each cut. Agent handoff and browser review can proceed independently once selection is safe. Cabinet work on withdrawal can start now; demonstrating correction comes last.

**December 14 proposal:** [Read open PRs, then put them in context](intxt-forge-mvp.md) brings a narrower browser review ahead of agent handoff. Forge work can be read before an intxt exists. Only selection creates an authored entry. This tests context and semantic structure without first requiring a recorded session, extensible UI or native-to-web patch transfer.

| Cut | Demonstration | Decision it forces, and who to ask |
|---|---|---|
| 1. Capture, then associate | Record first; create the intxt later, with no task/type decision up front. List recent local capture without Cabinet document IDs, select a real change and one cited contribution, and give them stable Body entries (1–2). Reorder or group them later. Keep an unrelated session, an unrelated op in the same log and tool output private. Reopen after a new edit. | intxt: define the retrospective selection, its published projection and what follows it. No mandatory Task/Change schema. `PromptTurn` embeds [tool output and diffs](../../src/intxt_core/work/session.rs); the later recorder writes turns together and places originals as shared into capture. Resolve separation and private-source ownership before supplying raw docs. Confirm safe supply and withdrawal with nodules. |
| 2. Cross-machine handoff | Two independent nodes exchange a request referencing evidence and a reply. A replacement session can discover what still needs an answer. Cite the exchange without granting the inbox. | intxt/swarmtxt: ordinary authored messages and targets first. Add a participation description (3) only if an independent client needs discovery. Verify attribution, offline delivery and actual bytes; defer a general chat protocol, global identity service and multi-proxy hosting. |
| 3. Browser review | A fresh authorized webnode opens the intxt with a bundled, unprivileged root, shows a real patch, reloads and receives the next change. Measure cold opening versus mirroring. A reader lacking session access still gets useful work. | claytxt: root socket, normal scoped handles, declared collection and lifecycle. nodules: reader-only bootstrap, schema availability, partial fetching and external vs supplied bytes. intxt: gaps, anchors, and generic fallback. Agent and browser cuts can proceed independently once the selection is safe. |
| 4. Extend and substitute | Add an unfamiliar trace without rebuilding the root. Swap two already available providers. Preserve inputs and comment targets. Open a second context with different settings and authority. | intxt + Clay: test the manifest boundary above. Introduce a recommendation (4), typed composition row (5) and settings (6) only as needed. |
| 5. Acquire temporarily | On a machine without that viewer, resolve its source drawer, inspect the release, decline or accept it, then close the review. No permanent install, global route change or lingering authority. Attempt network access without consent and show that it is denied. | Clay + nodules: separate retrieval, verification, schema admission, consent and activation. Scope contextual authority and remembered decisions to this application in this drawer; no class-of-drawer grant. Reuse ordinary demand; persist activation intent (7) only for a lifetime it cannot express. |
| 6. Selective access and correction | Correct a shared item, retain the discussion or mark an unresolved anchor, check a new reader and a second independently authorized intxt. | nodules + intxt: use the [ledger's redaction test](intxt-mvp-ledger.md). Delisting is not withdrawal. Report new access, existing plaintext and byte retention separately. Don't claim this works before the Cabinet contracts land. |

### First experiment: organize after the work

Enable one worktree, then do the work **before creating an intxt**. Include an unrelated edit in the same capture log. Only afterwards create an intxt and inspect recent captured work through a small native inventory: time, source and enough of a summary to choose it, without knowing Cabinet document IDs or deciding whether it is a Task, Change or Layer.

Associate one selected change and cite an independently authored result about its first revision. These become stable Body entries now; the raw observation does not gain a mandatory semantic type retroactively. Add a title or nested Body later without changing those targets. Continue the selected work and reopen from a fresh client with only intxt access. It should see the new revision without a final publish step, while the citation still refers to the original result. Inspect what the reader can actually fetch, including history and blobs, not just what `show` renders. No access to the original log, unrelated edit, session or tool output. Do not reconstruct activity from before capture was enabled.

The local **association** is the operational record connecting selected private evidence, a publication destination and an optional follow rule. It can have a durable cursor and produce a clean public projection, but it need not become a universal domain object or appear in every intxt that references the result. The Body entry is what readers and comments address. An explicit source such as a chosen ref can follow automatically; an arbitrary filtered worktree view must not silently start publishing future operations that happen to match.

Two details to settle before writing the association:

- **What moves?** Try following a deliberately selected change stream, not every operation in a checkout. Give the citation an addressable entry in `Body`. The [reference format](../../src/big_cabinet_core/reference.rs) rejects document heads in a stored `DatumReference`; use a `DatumPin` with heads inside the citation for a versioned datum. A Git commit ID fixes a Git revision, not the version of a discussion about it. No need to make the Body itself understand either kind of history.
- **What travels?** The local round trip uses a repository label and explicit base and tip for durable Git work, assuming independent repository access. [`GitCommitEntry`](../../src/intxt_core/work/entry.rs) can list this range without a pack and still reads existing pack-backed entries. Distinguish external prerequisites from explicitly supplied material. For a narrower selection than the capture document, supply a clean record containing only the intended material, never a filtered view of the original. The owned-source/shared-destination placement has been checked on one node, not across a peer handoff.

**Discovery question:** should the first reader-visible description point to the existing index, or is that index itself cheap enough? Start with the latter for the local round trip. Test with a cold peer and a growing body before generalizing. If discovery must be independent of body size, prefer a small endorsed pointer over a duplicate body or a search through every member. Decide where that pointer lives with nodules. No new universal app schema is needed to answer this.

## Prior art to return to when a cut needs it

- [Publication Manifest §5](https://www.w3.org/TR/pub-manifest/) separates reading order, included resources and external links. [Solid Type Indexes](https://solid.github.io/type-indexes/) and [IPLD Selectors](https://ipld.io/specs/selectors/) address discovery and partial traversal, not Cabinet authority.
- [Fresnel](https://www.w3.org/2005/04/fresnel-info/manual/) separates selection and ordering from formatting and rendering. [Arcs manifests](https://github.com/PolymerLabs/arcs/blob/master/src/runtime/manifest.md) give the host a root slot and participants subordinate slots. Neither requires us to adopt a universal layout or recipe planner.
- [The Weave](https://dev.theweave.social/concepts/overview.html) distinguishes groups, tools, assets and hosts. [Web of Things descriptions](https://www.w3.org/TR/wot-thing-description11/) separate semantic description from available interactions and protocol bindings. Both are useful tests beyond GUI presentation.
