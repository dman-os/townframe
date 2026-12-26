---
status: accepted
date: 2026-11-17
alias: ADR 049
amends: [cartridge-manifest-routines-permbinds-and-components]
related: [authority-actors-capabilities-and-grants, cartridges-nodules-and-operation-contracts, cartridge-identity-naming-and-dependencies, holder-bound-capabilities-and-channel-identity, cartridge-configuration-documents]
---

# One permission model for nodules and micros

**Status:** Accepted (operator, 2026-11-17), written by the nodules lane with the claytxt lane (sections 3, 5 and
the micro half of 8 are claytxt's). It amends ADR 047 §5: grants are per cartridge, in the person's nouns (§4.1). The
person-facing side is [FDR 009](../fdrs/2026-11-17-what-a-person-grants-a-cartridge.md).

Related: ADR 022 (actors and grants), ADR 027 (cartridges and nodules), ADR 028 (requests,
necessity, resolution), ADR 037 (holder-bound capabilities), ADR 044 (configuration documents),
ADR 047 (routines, permbinds, per-routine capabilities), "Clay on the node" (#129, signed by the
nodules lane 2026-11-17).

## Operator review, 2026-11-17 (the direction every section follows)

1. **Grants happen at runtime too, not only at install.** Like Android asking for the camera after
   the app has started: a cartridge may request access while it runs. The one-line story gains a
   runtime request path for micros and nodules alike.
2. **Runtime requests have one model on every surface.**
   - Micros request through a host service and await the answer (a future).
   - Nodule requests surface in the same UI. Workflows wait like micros. A plain routine files the
     request and fails its call at once with a typed **missing-authority** error.
   - The CLI has a pending-requests queue the person can accept or decline.
   - Missing authority is a conventional error that propagates: when cartridge X's micro calls
     cartridge Y's routine and Y lacks a grant, X can tell the person "Y needs permission for this".
3. **"Only this time" lasts until the current boot ends.** A boot is one run of the app and its
   node, from start to exit, not a restart of the machine.
4. **`atRuntime` as a permbind property goes away.** Any permbind can be requested at runtime under
   items 1–2; claytxt's §5 one-shot-versus-remember question is answered by items 2–3.
5. **Permbinds must also cover network access**: using the network to reach a host (fetch). Rich external
   services (GitHub, Google) should not be a micro's raw fetch: platform cartridges provide them, so
   a web-modelled micro is analysed in isolation and the general-purpose service cartridges are
   the trusted part.
6. **The user faces the cartridge, never its parts.** No routines, micros, nodules or permbind names
   on the default path. The questions are in familiar nouns: "may it read/write drawer X",
   "may it use data from cartridge Y", "may it use the network to reach host Z". Drawer access uses
   the same read/write/admin vocabulary as the node's other grants. The single consent and audit
   view per cartridge is the value; the subsystems may stay parallel underneath.
7. **One answer per question.** Granting a drawer to a cartridge once satisfies every permbind
   with the same or lesser rules; the person is never asked again for another permbind. Named
   drawer-set permbinds can stay for internal analysis, but they are not a user-facing
   distinction.
8. **Collections are "data from cartridge Y"**, granted at install like other access. They are not
   a separate Clay-only kind: the permbind system is the primary grant experience, and
   claytxt's asymmetry 4 is withdrawn.
9. **Fine-grained ACLs exist for risk analysis.** Per-routine `uses` plus shared local state let
   the registry (the blessed store) analyse statically what can flow where, e.g. a routine with
   fetch access and another with drawer access that share local state can exfiltrate that
   drawer. Consent shows the permissions *and* the risks the analysis derives; the registry may
   flag or refuse publishing very risky combinations.
10. **Built-in host services and cartridges keep isomorphic shapes** (6.2), so host services can
    later move into cartridges.
11. **This document stays the ADR-shaped proposal; the user-facing experience gets its own FDR.**

## 1. The story in one line, and what is already settled

**A cartridge declares the holes in its authority; installing proposes what fills them, and the
running cartridge may ask for more; a person grants, in the cartridge's terms; the runtime mints
one capability per routine or micro from what it declared and was granted; the services refuse
anything outside it, with an error that says what is missing; a changed grant re-mints before the
next call.**

Settled by ADR 047 (accepted 2026-11-13) and not reopened here:
- **Permbinds** are the cartridge's named holes, by kind: `#datum { nsid, read, write, create,
  delete }`, `#method { nsid, necessity, minRevision? }`, `#drawers { read, write, create, delete,
  resolution }`. Each access is `required` or `optional`.
- **`uses`** is a routine's ACL over the permbinds. A key names a permbind and takes no more than
  it declares; admission refuses anything else.
- **Grants** live in the cartridge config document (ADR 044). ADR 047 keys them by permbind and
  runtime; §4 proposes amending that, so a person answers each question once per cartridge.
- **One capability per routine**, from `uses` ∩ grants, minted at start and re-minted on a grant
  change. Dispatch and the docs service refuse what it does not cover.
- **Confused deputy:** a call to another cartridge passes none of the caller's access.

What this proposal adds:
- the micro side on the same terms ("Clay on the node" §2);
- grants per cartridge in user-facing nouns, and runtime requests with a missing-authority error (§4);
- access narrowed by datum kind inside granted drawers, and a permbind kind for network access, `#net` (§2);
- how a service's own handle is reached (§6.2), and the gaps that show the minting path is incomplete
  (§7);
- the per-routine ACLs as the input to a static risk analysis (§9a).
The person-facing side is FDR 009 (operator review item 11).

## 2. Declaration: the nodule side [nodules]

A cartridge's manifest is the only declaration. Nothing a running component says about itself
widens what it holds (`big_nodule/egress.rs`: the signer comes from the executor's workload
table, never from the request).

- **Permbinds are cartridge-level.** A cartridge's nodule and micro draw on one list. Granting
  reasons about that list once; each runtime is granted separately.
- **Routines declare `uses`.** Today a routine's `uses` lowers into up to three handles
  (`big_nodule::executor::RoutineCapabilities`): a dispatch handle (the methods it binds), a
  docs handle over the cartridge config document (its `#datum` kinds) and a drawers handle (its
  `#drawers` access and the create flag). `big_nodule/state.rs` builds those scopes from `uses`
  and the granted drawers.
- **The authoring surface lowers into the manifest, never around it.** Permbinds and `uses` are
  written with the manifest-authoring code that exists, behind a builder that is pleasant to write;
  the manifest stays the artifact that is admitted, granted and audited.

**The default shape of access is a datum kind in a drawer** (operator, 2026-11-17): "read datum
type X from drawer Y", where Y is a named drawer, a drawer type, or the drawers of a cartridge.
Today `#datum` narrows only the cartridge config document, and a granted drawer is reached whole
through the drawers handle. The revision: a routine's `#datum` kinds narrow its access inside every
drawer it was granted too, so its docs handle maps each reached document to those kinds
(`DocScope`'s `DatumKinds`, ADR 047 §6). Broad access ("any datum in this drawer") is an explicit
permbind added when something needs it, never the default. Narrow defaults are also what makes the
risk analysis (§9a) say something specific.

How kinds combine (operator, 2026-11-17/18, D52 and D55):
- **A document named directly in a scope keeps its own kinds.** A drawer reach's kinds do not widen
  it, even when the document is also a member of a reached drawer. Naming a document is the narrower,
  deliberate statement, so it wins.
- **A drawer reach has separate read and write kinds** (#178), so "read every kind, write only notes"
  is expressible.
- **A drawer reach with Read or more reads the drawer's own document**, its public root (ADR 019), at
  the reach's readable kinds. That document is not a member of its own drawer, so a reach used to see
  nothing of a drawer's descriptor, although ADR 019 gives that document to the drawer's Read
  participants. **Writing it through a reach stays refused.** A cartridge keeps its records in the
  drawer's content documents. The public root holds the descriptor, the roster and broad identity
  datums (a marker, a title), and churny state there grows the history every Read participant
  replicates (operator, 2026-11-18, withdrawing a proposal to let Write reaches write it).
- **`branch` requires read of the whole source document.** A branch is a new document, not bound by
  the source's grants, so it would carry out every kind it copies.
- **`merge` checks what it changes.** Each datum a merge changes is checked against the actor's write
  kinds on the target, and only those datums need read on the source. Requiring every kind on both
  sides would refuse merges that only touch what the actor may write. This is what keeps the original
  design's guarantee for branches the runtime makes for a routine: the routine writes only what it may
  on its branch, so merging the branch back carries only authorized writes, and a branch someone else
  wrote to cannot smuggle writes the merging actor lacks.
- **Datum-reference edges show targets the caller cannot read.** Every field an edge carries is
  already in the readable origin's reference, so hiding the edge would hide nothing.

**Network access is a permbind kind** (operator review item 5; named `#net` after Deno's `--allow-net`,
D53): `#net { host, port?, methods?, browser? }`, a host a routine or micro may use the network to reach. It
gates a routine's outgoing `wasi:http` requests to URLs that are not the node's own `dispatch.local`,
and is the permbind raw `wasi:sockets` will use later.

- **Syntax is Deno's `--allow-net`** (operator, 2026-11-18, D56), so it reads as people and agents
  already know it. `host` allows any port, and `host:port` allows only that port. There is no scheme:
  `http://h:8443` and `https://h:8443` are the same destination. IPv6 literals go in brackets:
  `[::1]:8000`. The host matches exactly and case-insensitively, with no wildcards; `methods` (HTTP
  verbs), when present, limits the verbs. This replaces the first cut's rule that a missing port meant
  443, which matched no convention.
- **The resolved address is checked again at connect time** (D56, after wasmCloud's
  `EgressAddressPolicy` in our wash fork, `host/egress_policy.rs`). The permbind and grant name a
  host, but DNS decides where the connection goes, so a granted name that resolves to `127.0.0.1` would
  otherwise reach the person's own machine (DNS rebinding included). Every address actually dialed is
  refused if it is loopback, link-local (the cloud metadata address included), unspecified, multicast
  or documentation space, in every spelling, IPv4-mapped IPv6 included. **Private ranges (RFC 1918,
  ULA, carrier-grade NAT) are refused too**, where wasmCloud allows them by default: wasmCloud targets
  clusters, where a private address is a sibling service, but a node runs on a person's device, where
  the LAN (router, NAS, printers) is as sensitive as localhost.
- **A guest's loopback is its own.** Naming `127.0.0.1` or `localhost` never reaches the machine. The
  machine's loopback is reachable only through one reserved host name, as wasmCloud's
  `host.wasmcloud.internal` is: only when the cartridge holds a `#net` grant for that name and port
  *and* the node's own settings allow host loopback. Neither the cartridge's author nor the person
  granting can open it alone.
- **Redirects are not followed by the host.** A guest that follows one makes a new request, which is
  checked like any other. **Amended 2026-12-15:** that is the native profile. A browser-workable
  permbind's redirects are followed by the host, as a browser follows them (see Review notes).

A rich external service (GitHub,
Google) is not a raw network grant: a platform cartridge provides it as methods, and a cartridge that wants it declares a
`#method` on those methods. The general-purpose service cartridges are the trusted part; the
cartridges that use them are analysed without network access.

## 3. Declaration: the micro side [claytxt]

> **Amended by [ADR 050](2026-11-18-cartridge-surfaces-and-the-micro-manifest.md):** a micro's `requires` is gone; a micro reaches another provider's method or view through a permbind named in its `uses`, and the supplier and start order derive from it. A cartridge may have several micros, each with its own `uses` and handle.

**A micro declares `uses` exactly as a routine does, once per micro.** Each key names one of the cartridge's
permbinds and asks no more than it declares; admission applies the routine rule unchanged. A micro has no routines,
so its `uses` sits on the micro contribution (`Contribution::Micro`, "Clay on the node" §5). Its handle is derived
like a routine's (§4.1): `uses`, narrowed by the permbinds' rules, intersected with the **cartridge's** grants.
There are no micro-specific grant datums: `grant/drawer/…`, `grant/cartridge/…`, `grant/net/…` and
`grant/method/…` feed the micro and the nodule alike, and each one's `uses` keeps them apart. The default shape is
§2's: a datum kind in a drawer, with broad access an explicit permbind.

6.1 fits as written: the `micros` service actor holds the union as a delegator and mints each micro's handles with the
micro's actor as subject. So does 6.2: a micro binding `blobs.put` gets a blobs handle like a routine.

Asymmetries with the nodule side, stated explicitly:
1. **When the handle is minted.** A routine's handle is minted when the cartridge starts. A micro's is minted when its
   host binds an incarnation (micros start eagerly or on demand; a disabled micro holds nothing). It is shared by every
   mount of that incarnation, and retracted when the incarnation drops (Clay shutdown is RAII). A grant change
   re-mints it under 6.4's order.
2. **The guest never holds the handle's bytes.** The host attaches the handle to each `dispatch.local` and docs call;
   the guest names only the method. This matters more for micros, whose code is user-editable (the TS tier). On the
   web, the page is the host and the micro still runs in wcmp's sandbox, so the same holds.
3. **UI sinks are reads and sends.** A micro reads not only through `fetch` but by rendering: an `<img>` whose source
   is a blob, a CSS `url()`. The host resolves a sink on the surface and checks it against the micro's handle, as for
   a call. A sink source outside the node (an `https:` image) is network access and needs a `#net` permbind like
   `fetch` does; without one the host refuses it rather than loading it (micros have no ambient egress). §9a counts
   sink reads as reads and external sinks as outward sends, so "this micro can show your photos" and "this micro
   loads images from Z" are visible to the analysis. Nodules have no sinks.
4. **Withdrawn (operator review item 8).** Collections are "data from cartridge Y", granted at install through
   `grant/cartridge/<Y>` like other access; they are not a Clay-only kind. What follows for Clay:
   - A collection shared between micros of the **same** cartridge needs no grant; it is the cartridge's own data
     (like a nodule's local state), declared in `uses` so §9a sees the flow.
   - A collection another cartridge publishes is reached through a permbind on that cartridge's data, granted as
     `grant/cartridge/<Y>`. The capability bank keeps enforcing it on the Clay side; the bank's handle is minted from
     that permbind, so it is one more domain handle under 6.2, not a separate grant path.
   - **Embedding another cartridge's presentation** (`mount-component`) is a reach to Y's exported surface, so it is a
     `#method`-shaped permbind on Y's presentation, proposed and accepted at install (§4.4). The embedded micro renders
     with Y's own handle, never the embedder's (the confused-deputy rule). Props the embedder passes are a flow from
     X to Y, which §9a counts.
5. **Calling its own cartridge's nodule.** Still a declared `#method` in `uses`, like any call; one grant per
   cartridge (§4.1) means the person is not asked twice for it, but the micro's `uses` must still name it.

## 4. Grants [both]

### 4.1 A grant is per cartridge, in the person's nouns (amends ADR 047 §5)

The person answers questions about the cartridge, never about its parts (operator review items 6
and 7), so a grant records the answer to that question, once:
- `grant/drawer/<drawerId>` → `{ access: read | write | admin }`, the node's grant vocabulary;
- `grant/cartridge/<cartridgeId>` → `{ access }`, "may use data from cartridge Y" (its collections
  and datums included, item 8);
- `grant/net/<host[:port]>` → `{}`, "may use the network to reach Z";
- `grant/method/<nsid>` → `{}`, "may use Y's method", and `grant/authority/<prefix or *>` →
  `{}`, "may use methods under this namespace". They are two kinds because an NSID-shaped
  name is both a valid method and a valid authority prefix, and dev takeover needs the two
  apart (ADR 028 §3; operator, 2026-11-18). Most are proposed and accepted at install (ADR 047
  §10).

Permbinds no longer carry grants of their own. Each routine's or micro's handle is derived: its
`uses`, narrowed by its permbinds' rules, intersected with the cartridge's grants. Granting drawer X
read access satisfies every permbind that needs read on X or a drawer like it, whichever runtime
or routine holds that permbind, and the person is not asked again. Named drawer sets stay in the
manifest because the analysis (§9a) and the runtime need them, but they are not a question.
The grant datums are written only by the cartridges service (`setGrant`), never by the cartridge
(ADR 044 §6).

What this drops from ADR 047 §5: the per-runtime split (`nodule.grant/…`, `micro.grant/…`). One
cartridge-level grant feeds both runtimes. What the split bought, a nodule and a micro reaching
different things, is kept by each one's `uses`, which the grant never widens.

### 4.2 Runtime requests

Access can be requested while the cartridge runs, not only at install (operator review items
1–4). Any permbind may be requested at runtime; there is no `atRuntime` property.
- **The request** names a permbind (and, for a drawer set, may let the person choose the drawer).
  It is filed by the runtime on the cartridge's behalf, never written by the cartridge.
- **One queue, every surface.** Pending requests are node state the shell shows, the micro's host
  shows, and the CLI lists (`day grants pending`, `accept`, `decline`). A person answers it once,
  wherever they are.
- **"Only this time"** is a grant that ends with the current boot: this run of the app and its node
  (operator, 2026-11-17), not a machine restart. "Allow" writes the grant datum.
- **A declined request stays declined for the boot** (operator, 2026-11-17): the same permbind is
  not asked again until the app and node next start, so a routine that retries cannot prompt in a
  loop.
- **Requests are explicit.** Nothing files a request implicitly on a failed call (operator,
  2026-11-17): a micro or routine may decide to go on without the access, so only it can decide to
  ask.
- **Who waits.** A micro awaits the answer (a future from its host service). A workflow waits as
  workflows do. A plain routine files the request and fails its call at once with the
  missing-authority error below; the caller retries once the person has answered.
- **As built for nodules (5a; the operator's review is pending, D53).** Every routine always holds a
  handle for filing requests, whatever its `uses`, because asking is how it reaches what it lacks.
  **Allow never narrows**: it grants exactly what was asked or nothing, because a cartridge holding
  something other than what it asked for would act on a wrong picture of its access. **Answered
  requests are kept until the boot ends**, which is what makes "declined stays declined" and "only
  this time" hold.

### 4.3 The missing-authority error

Every service refuses an ungranted call with one conventional error, carried through dispatch and
across cartridges unchanged: `MissingAuthority { cartridge, permbind, request? }`. It names the
cartridge that lacks the access (not necessarily the caller), the permbind, and the pending request
if one was filed. So when cartridge X's micro calls cartridge Y's routine and Y lacks a grant, X
receives Y's `MissingAuthority` and can tell the person "Y needs permission for this", with the
request to answer. It is distinct from `Denied`, which means the access will not be granted (the
rules forbid it), not that nobody has said yes yet.

**Interim (operator, 2026-11-18, D53):** dispatch and `#net` answer `MissingAuthority`; the drawers
and docs services still answer `Denied` until a micro needs the difference. Doing it properly means
the handle's scope carries the permbind each reach came from, so the service can name it; until then
those services can't tell "not granted yet" from "never".

### 4.4 Unchanged

- Candidates are proposed automatically and a person accepts (ADR 047 §10).
- An upgrade that widens required access leaves the cartridge not startable until granted
  (ADR 028 §3).

## 5. Consent and runtime requests: the micro host's side [claytxt]

§4.2 defines one pending-request queue on every surface. This section is what the micro host and the shell add to it.

**Asking.** A micro asks through an MDK host service: `ctx.request(permbind)` (or `ctx.request_drawer(permbind)` for
a drawer-set permbind, where the person picks the drawer). The host files the request into the node's queue on the
cartridge's behalf, under the micro's actor; the micro never writes it. The call returns a future that resolves to:
- `Granted`: answered "allow" or "only this time". The host re-mints the micro's handle (6.4) **before** resolving,
  so the micro's next call succeeds;
- `Declined`: answered no. §10 decides how long the same request stays suppressed;
- the future stays pending while nobody has answered. The micro may drop it; the request stays in the queue.

A micro does not ask for what its `uses` doesn't declare: admission already refuses it, and `request` takes only a
declared permbind.

**Missing authority from a call.** A call that fails with `MissingAuthority` for the micro's own cartridge (§4.3)
carries the request the runtime filed, if any. The MDK lets the micro await that request (`ctx.await_request(r)`)
instead of filing a second one. Proposal: the MDK never files implicitly on a failed call; a micro asks explicitly,
so a prompt is always tied to something the person just did.

**The prompt is the shell's.** The person sees one prompt, drawn by the shell on a trusted surface the micro can
neither style nor read:
- It names the cartridge and asks in the person's nouns (item 6): "may *Photos* read your *Camera roll* drawer?",
  "may *Photos* use the network to reach `example.com`?". Never a micro, routine or permbind name. The §9a risks of
  saying yes are shown beside it.
- Answers: **Allow** (writes the grant datum through `setGrant`), **Only this time** (a grant that ends with the
  boot, item 3; an incarnation that restarts within the boot keeps it), **Don't allow**.
- For a drawer-set permbind, the prompt is the powerbox: the person picks among drawers the micro never sees, and
  only the pick is granted.
- **When it appears.** If the asking micro's cartridge has a visible surface, the shell shows the prompt over it. If
  not (a background incarnation, or a request filed by a routine), it goes to the shell's pending list and the CLI
  queue only, with no interruption. One request is answered once, on whichever surface the person uses.

**Another cartridge's missing authority** (item 2). When X's micro calls Y's method and gets Y's
`MissingAuthority { cartridge: Y, request }`, X may show "Y needs permission for this" and offer the request. The
prompt is still the shell's and is about Y: X can surface Y's request but never answer it, and answering it changes
only Y's grants. X never gains anything from it.

## 6. Minting and enforcement [nodules]

### 6.1 Who mints, and from what

Each handle a routine holds is minted by the runtime's service actor (for nodules, the `nodules`
subsystem actor, `state.stores.parent`) and bound to the routine's nodule actor as `subject`
(ADR 037 §5). So **the service actor must itself hold, durably, every right it hands down.** A
right it does not hold cannot be minted for any routine, whatever the grants say. §7's first gap
is exactly this.

The rule this proposal states: a runtime's service actor holds the union of what its cartridges
may be granted, as a *delegator*, and uses none of it on its own behalf beyond its bootstrap
work. Least privilege applies to the routines' handles (which are `uses` ∩ grants), not to the
delegator. Precedent: snapd's `snapd` holds every interface it connects; a Fuchsia component
manager routes capabilities it does not use itself.

**A runtime grants itself first, then its children** (operator, 2026-11-18, D56). Every grant a
cartridge actor holds sits on an explicit grant to the runtime's service actor, made while someone
with the authority to give it is present:
- **A drawer the cartridge creates** is owned by the service actor, and the service actor grants the
  cartridge actor access to it. So the cartridge reaches what it made, without a rule that the create
  permission counts as consent to a grant nobody answered. Ownership already works this way: a
  create records the handle chain's originating actor as owner (`big_cabinet/drawer/create.rs`), and
  a routine's drawers handle is minted from the service actor's identity, so the owner's durable
  Admin lands on the service actor. The missing step is the grant down: the runtime only sees the
  create if it makes the call, so creation goes through the runtime rather than a raw `create` flag
  on the routine's drawers handle (operator's call pending, 2026-11-18).
- **An existing drawer granted to a cartridge** (`setGrant`, or Allow on a request) is granted to the
  service actor in that same call, using the granter's authority over the drawer. The runtime then
  grants it down to the cartridge actor (`apply_grant`). Before this, the runtime tried that second
  step on its own authority, which holds none of the person's drawers, and failed with `Denied`.
- **Why the parent needs its own grant.** A channel may act as its actor's descendants (ADR 037,
  question 2), so the service actor can already act as any of its cartridge actors: it opens them and
  mints their handles. That rule is about who may *act as* an actor. Keyhive and the authority still
  let an actor hand down only what it holds itself, so the parent's own grant is what makes the
  hand-down possible. Nothing depends on "a child's grant lets the parent act".
- **The hold must outlive the call that made it.** A drawer grant made from a capability, which is
  how `GrantDrawer` works, lives only in the grants actor's memory, tied to that capability
  (`big_cabinet/grants.rs`, the `temporary` map). Capabilities die at restart (ADR 037), and at boot
  nobody with authority over the person's drawer is present to make the grant again. So the service
  actor's hold on a granted drawer has to be a durable grant, stored as an owner's Admin is (source
  `None`, in SQLite). The grant call writes it with the granter's authority, and the runtime removes
  it once no cartridge's grant needs the drawer (operator's call pending, 2026-11-18). It is still a
  node-local row, not a keyhive delegation, so nothing about it syncs.
- **The hold is Admin** whatever the cartridge gets, because `GrantDrawer` requires Admin of whoever
  hands access down. That is the delegator role above, not access the service actor uses.
- The same holds for the `micros` service actor.

### 6.2 Every service domain, not only dispatch

A call reaches a service through dispatch (the routine's dispatch handle admits the NSID), and
the service then demands its own domain handle: docs a doc capability, drawers a drawer
capability, blobs a blobs capability. `RoutineCapabilities` mints only three of these (dispatch,
config docs, drawers), so a routine that binds `blobs.put` passes dispatch and is refused by
blobs (§7's second gap).

A domain handle mixes two things. Its method-level part (`BlobsScope.put`) only repeats what
dispatch already checked: may this routine call `blobs.put`. Its resource-level part
(`BlobsScope.read` and `BlobsScope.drawers`, which reaches the blobs pinned in a reached drawer's
inventories at Read or more; a doc capability's documents) says *which* resources, and dispatch
cannot.

Proposed:
- **The method-level part follows from the `#method` permbind.** A routine that may call a
  method gets the service handle part that method needs, minted by the service actor as in
  6.1. Which part each method needs is stated once, beside the method's definition in
  `method_core`, so the lowering is a table the runtime reads, not code per service.
- **The resource-level part follows from the grants** (drawers, datum kinds, cartridges, §4.1).
- **Later, method-level flags leave the service handles** and dispatch alone checks
  methods. Built-in services and cartridge-provided services then have the same shape: a
  handle names resources, dispatch names methods (operator review item 10).

Alternative considered: a permbind kind per domain (`#blobs { put, read }`). Rejected for now:
it puts service structure into every manifest, and a cartridge cares that it may call `put`, not
which capability domain enforces it.

### 6.3 Enforcement points, unchanged

- Dispatch refuses a method outside the routine's dispatch handle.
- The docs service refuses a datum kind outside the doc handle (`DocScope.read`/`write` map each
  doc to `DatumKinds`).
- Each domain service refuses outside its own handle.
- Holder binding (ADR 037): a handle works only for the actor it is bound to, so a component
  presenting another routine's or nodule's handle is refused.

### 6.4 Revocation

Before a changed grant's handles are retracted, dispatch registers the nodule not ready, so a
call between retraction and re-mint is answered retryably and never with the old or a wider
handle (`apply_nodule_capabilities`). Micros follow the same order through their host.

## 7. Gaps this closes [nodules]

(a) **A routine's drawer `create` cannot be minted on a real node.** `ensure_shared_config_drawer`
(`big_nodule/lib.rs`) revokes the `nodules` service actor's create-drawer right once the shared
config drawer exists, as least privilege. Routine drawer handles are minted under that same actor
(`state.rs`, `MintDrawerCapability` with `create`), so any routine whose `uses` asks for `create`
gets a failed mint. The new test for drawer `create` passes only because it grants the right
back. Fix by 6.1: the service actor keeps create-drawer as a delegator and the revoke goes.

(b) **A nodule with a `blobs.put` permbind cannot reach blobs.** Blobs mints handles only for the
operator's root capability or a holder of a wider blobs handle (`big_blobs/service.rs`,
`MintBlobsCapability`), and nothing mints one for a routine. The guest-bodies test mints from the
harness meanwhile. Fix by 6.2, with the `nodules` service actor holding a blobs handle as a
delegator per 6.1.

## 8. The cartridge-level parent actor [both]

**Recommendation from both lanes: keep the `micros` and `nodules` subsystems parallel, with no
cartridge-level parent, until something needs one that the config document cannot give.**

### Micro half [claytxt]

The operator's item 6 settles the person-facing side: the person sees only the cartridge, in one consent and audit
view, and §4.1 puts grants on the cartridge, not on an actor. So a parent actor is not needed for consent or audit.
That leaves only implicit access between a cartridge's own runtimes, which §3 asymmetry 5 rejects. Keep the
`micros` and `nodules` subsystems parallel underneath, as the nodule half agrees.

### Nodule half [nodules]

Nothing on the nodule side needs a parent either:
- Minting does not depend on the tree above the subject: every routine handle is minted by the
  `nodules` service actor with the nodule actor as subject (§6.1). A parent would sit above the
  nodule actor and change no mint.
- Holder binding (ADR 037) admits a channel to act as its descendants. A cartridge parent would
  let one runtime's channel act as the other runtime's actor, which is exactly the implicit
  cross-runtime access the micro half rejects.
- Grants already group by cartridge, because both runtimes' grants live in its one config
  document (ADR 044), and disabling the cartridge retracts both runtimes' handles.

## 9. Prior art [both]

- **snapd plugs and slots** (§2, 6.1): a snap declares plugs; `snapd` holds every interface it
  connects and mediates the connection. The service actor as delegator is the same shape.
- **Fuchsia `use` and capability routing** (§2, 6.1): a component `use`s only what it declares,
  with `availability: required | optional`; the component manager routes capabilities it does not
  use itself.
- **Android runtime permissions** (§5): "only this time" versus "allow" is the one-shot pick
  versus "remember".
- **The Sandstorm powerbox** (§5): the picker is drawn by the trusted shell, the app never sees the
  candidates it was not given, and a pick is an introduction of exactly what was chosen.
- **polkit** (§4): operator-level approval is an explicit act (`auth_admin_keep`), never ambient
  authority, matching ADR 043's client identity.

### The WASI component ecosystem (operator request, 2026-11-17)

Our guest/host boundary is WASI interfaces, so these are the closest precedents. Read 2026-11-17
from the projects' public docs; versions move, so recheck before citing details.
- **WASI itself** is capability-based and deny-by-default: each capability is a separate import, a
  host instantiates a component with only the imports it grants, and the imports are in the
  binary, so the surface is statically inspectable. WASI does not fix how fine-grained a check is;
  each interface sets its own. *For us:* admission can check that a component's imports are no
  wider than its routines' `uses` justify (no `wasi:sockets`, no `wasi:filesystem` without local
  state), and §9a can read the imports as well as the manifest. The fine-grained part is ours to
  add, as here.
- **Spin** declares access per component in its manifest: `allowed_outbound_hosts` (deny when
  omitted, and an advisory warns against the `"self"` shorthand in favour of explicit hosts) and
  `key_value_stores` (no store unless listed). Its open question is whether a composed dependency
  inherits its parent's access; the proposal there is not to, with a deny adapter. *For us:*
  `#net` is `allowed_outbound_hosts` with explicit hosts only; components composed into one
  routine share that routine's handle, which ADR 047 §6's stated limit already covers.
- **wasmCloud** grants a capability when a component imports a WIT interface and the host has a
  provider linked to it. Links can be removed at any time, which denies the capability at once. An
  optional policy service, off by default, decides whether a component may start or invoke a
  provider, and can revoke earlier decisions; host invariants hold regardless. *For us:* link
  removal is our retract-and-re-mint (6.4); the policy service is the registry's role in §9a, as
  an external decision point that never loosens what the host enforces.
- **wasi-virt** composes an adapter onto a component that denies, passes through or virtualizes
  each WASI interface. *For us:* a way to host an untrusted component (a user-edited TS micro)
  whose imports are cut down by composition before it runs, rather than trusting host
  configuration alone.
- **Wassette** (Microsoft's agent tool runtime on Wasm components) keeps a per-component policy
  (network hosts, storage paths, environment variables) and grants at runtime through its CLI and
  tools (`wassette permission grant network <component> <host>`), persisted to the policy and
  effective at once. *For us:* the closest precedent for §4.2's runtime grants and the
  `day grants` CLI.

None of them has a person-facing consent model or a flow analysis across a package's parts; those
are this proposal's additions (§4, §9a).

## 9a. Risk analysis from the ACLs [nodules]

The per-routine and per-micro `uses` exist so the system can say not only "X wants Y" but "X wants
Y, and this is what can follow from it" (operator review item 9). Because every reach is declared,
the analysis is static: it reads a cartridge version's manifest, needs no execution, and gives the
same answer on every node and in the registry.

- **The graph.** Nodes are the cartridge's routines and micro, and the resources their `uses`
  name: datum kinds in drawers (read or write), other cartridges' data, methods, network hosts, and
  the cartridge's own local state and revisioned stores. Edges are the declared accesses.
- **Flows.** Data read by a routine can reach anything that routine can write or send. Across
  routines, data flows through anything one writes and another reads: shared local state, the
  cartridge's settings, a datum kind both reach. The analysis takes the transitive closure.
- **Risks** are flows from a sensitive source to an outward sink. The first rule is exfiltration:
  a path from a drawer's data to a network host, whether one routine holds both or one writes local
  state another sends out. It is reported with its path ("`sync` can send what `reindex` reads
  from your Photos drawer, through their shared local state `cache`").
- **Where it is shown.** The consent screen (the FDR) lists the permissions in the person's nouns
  and the risks beside them. The registry runs the same analysis at publish and may flag or refuse
  a version whose risks cross its policy; a node installing from elsewhere still shows them.
- **What it cannot see.** Two routines served by one component instance could exchange data in
  memory (ADR 047 §6 states this limit), so the analysis treats a component's routines as one
  unit for flows, and the per-routine split only sharpens reports within that bound. Platform
  cartridges (§2's GitHub or Google services) are trusted to do what their methods say; a
  cartridge using them is analysed as calling those methods, not as holding their network
  access.

## 10. Open questions [both]

Answered by the operator's review: `#datum` narrows inside granted drawers (§2); a method
states the handle part it needs beside its definition in `method_core` (§6.2); the authoring surface
is the existing manifest code behind a builder (§2).

Answered 2026-11-17 (operator, second pass):
- Drawer "types" are out of scope; drawer labels (sensitive and the like) come later and will be
  what a permbind names beyond a drawer id.
- A declined request stays declined until the app and node next start (§4.2).
- Requests are explicit only; the MDK never files one on a failed call (§4.2, §5).
- Invisible requesters: a pending panel for permission requests and other human-in-the-loop work,
  plus notifications (§5).

Still open:
1. Where a UI sink checks its handle (micro question 1 below): undecided.
2. **Grants on sister nodes** (D56). A grant datum lives in the cartridge config document in the
   shared config drawer (ADR 044), so it will sync to a sister node. The node-local grant to that
   node's service actor (§6.1) does not sync, and the person whose authority it needs is not present
   when the datum arrives. Who makes it there is for the sister work (ADR 038).
3. **A nodule's own drawers by default** (operator, 2026-11-18): a nodule may create drawers for its
   own work without declaring a permbind, like an XDG data directory, owned per §6.1. Settle the
   shape with the drawer rework under way (automata lane) before building it.

Micro side [claytxt]:

The earlier one-shot-versus-remember question is answered by §4.2 (the boot-scoped "only this time"), the Clay-local
access question by item 8, and the nodule `atRuntime` question by §4.2 (one queue, no `atRuntime`). Still open:
1. **Where a sink checks its handle** (§3 asymmetry 3): on the host surface, as proposed, or through a docs or blobs
   call the host makes for the micro? This decides how `<img>` of a blob works on Wry and Blitz.
2. **Embedding as a `#method` reach** (§3 asymmetry 4): is a presentation a method of Y's, for the permbind and
   the analysis, or does it need its own kind?
3. **Explicit requests only** (§5): answered, explicit only.
4. **Prompts for invisible requesters** (§5): answered, a pending panel for human-in-the-loop work plus notifications.

## Review notes

### 2026-12-15 — `#net` states which client performs the request (nodules lane, Slice 1 of the nodule runtime roadmap)

§2's `#net` permbind gains `browser?: boolean`, true when absent: whether a browser's `fetch` can perform what the
permbind declares. The node's client is a value (`big_nodule_exec::egress::NetPlatform`), decided by the node's
composition (`NodeComposition::net_platform`) and threaded through the executors' `boot`: what performs a request is
the composition's choice, not the target the node happens to be compiled for.

- **A browser-workable permbind means the same thing on every node.** Its requests are held to what a browser's
  `fetch` can send, on native nodes too: HTTPS only, no verb a browser forbids (`CONNECT`, `TRACE`, `TRACK`), no
  forbidden request header (the WHATWG list, the `proxy-` and `sec-` prefixes, and a method-override header naming a
  forbidden verb), no credentials in the URL, and `Set-Cookie`/`Set-Cookie2` hidden from the guest. A node refuses
  such a request rather than sending something the guest did not write, where the web would drop it without a word.
- **Admission refuses what the web cannot perform.** A permbind that states `browser: true` may not list a forbidden
  verb or name the host-loopback sentinel.
- **The browser profile widens no address.** A browser's `fetch` can reach `https://localhost` and the LAN, but a
  browser-workable permbind is held to the address rule every permbind is: it may not name `localhost` or a private
  address by literal. An envelope has to mean the same thing on every node, and a `#net` grant is a grant to reach a
  named service on the network, not a grant to reach the services on the person's own machine from a page. What is
  left to a webnode is what no node can check at admission: where a public name resolves, and whether the destination
  answers the page's origin. The browser's resolver and CORS rules decide that. The native node refuses private and
  special ranges at the dial, whichever the name resolved to. A webnode reaching a local companion service over HTTPS
  would be a deliberate widening of this rule with a grant of its own, not a consequence of the browser profile.
- **Redirects are followed by the host for a browser-workable permbind**, which amends §2's rule above; that rule now
  describes the native profile, where the guest follows a redirect itself. On a native node every hop is put through
  the same authorization before it is sent, the verb and body change as a browser's would, a hop to another origin loses
  its `Authorization`, and more than twenty hops fail the request. **On a webnode the browser follows them itself and
  shows no hop**, so nothing can be authorized before it is made: the URL the answer came from is put through the same
  authorization, and the answer is withheld when the routine may not reach it. The request to that origin has then
  already been made; what the guest is denied is its answer. That is accepted for now: closing it needs a client that
  can ask before following, and the web offers none (`redirect: "manual"` answers an opaque redirect with neither
  status nor `Location`).
- **A webnode never performs a native-profile permbind.** No grant request is filed for one, and a call only it allows
  is refused as unperformable rather than left waiting for a grant; a `grant/net` written on another node and synced
  here is inert. Writing such a grant through `setCartridgeGrant` is not refused.
- **A body on `GET` or `HEAD`** is still sent by the native client and refused by the browser's `fetch`; a routine
  that needs one states `browser: false`.
