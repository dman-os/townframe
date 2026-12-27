---
status: accepted
date: 2026-11-28
alias: ADR 066
amends: [holder-bound-capabilities-and-channel-identity]
related: [default-privacy-identity-per-drawer, big-automata-membership-is-not-authorship, node-orientations-and-the-relay-alpha, what-a-node-is]
---

# Open versus serve, and identity above nodes

**Status:** Accepted in **direction** (operator, 2026-11-28). Decisions 1 to 4 are settled and, revised 2026-11-28, built (the multi-individual work, phases 0 to 5 of [the design](../scratch/big-hive-multi-identity.md)).
Decision 5 is new ground that the operator describes as still blurry; it is recorded as a direction with its open
questions listed at the end of the Decision section, not as a design.
[ADR 074](2026-12-02-one-machine-per-document.md) supersedes per-individual document views, and
[ADR 075](2026-12-02-one-iroh-endpoint-per-node.md) supersedes the requirement for an endpoint per individual.

**Evidence:** [`docs/scratch/adr-evidence/066.md`](../scratch/adr-evidence/066.md).

**Amends:** [ADR 037](2026-11-10-holder-bound-capabilities-and-channel-identity.md) (its mapping of a connection to a node key).
**Related:** [ADR 067](2026-11-28-default-privacy-identity-per-drawer.md) (why identities are per context),
[ADR 060](2026-11-28-big-automata-membership-is-not-authorship.md) (sessions are per principal),
[ADR 038](2026-11-10-node-orientations-and-the-relay-alpha.md), [ADR 033](2026-11-04-what-a-node-is.md).

## Context

Until 2026-11-26 a node had **one** 32-byte key, and it was three things at once: the keyhive individual, the subduction
signer, and the iroh endpoint key, all derived from one seed. Fifteen sites in the old code assumed "node key = peer key".
Nothing checked that the subduction handshake signer matched the iroh endpoint id (the subduction fork has since added that check for the node's own principal; see decision 4).

Three pressures broke that assumption:

- **Shared principals.** An invite link, or a well-known key that gives public access to some resources, is a keyhive principal
  whose private key is deliberately shared. To use one a node must present *that* principal to a peer, not (only) its own
  (the November Automerge post replaced keyhive's `Public` principal with exactly this pattern).
- **Serving apart from storing.** A process that only reads, writes and queries a store should not need a network identity, and
  several processes should be able to share one store while one serves it (`docs/DEVDOC/log.md`, "Multiprocessing": "only a single
  process should ... participate in sync").
- **Privacy** (ADR 067): if one identity is used across every context, every relay and member can link them.

Upstream already authenticates a subduction connection **as a keyhive identity**: `subduction_keyhive`'s connection policy
accepts a peer id that is a well-formed keyhive identifier (and nothing more, so a fresh peer can connect before it has learned
the certificates that grant it anything), and its fetch and put policies check the peer's keyhive power over the document. A peer id
is the member's id, with an optional suffix "to distinguish between multiple connections or roles for the same cryptographic identity".
So the connection identity *is* the keyhive identity; the iroh endpoint is only the transport.

## Decision

### 1. Opening a hive is separate from serving it

- `BigHive::open` is storage plus local read, write and query. It starts no network, no peers, no rounds, and needs no network
  identity. A **serving node** (an identity plus an endpoint) is started separately and runs subduction, keyhive rounds, the content path
  and Hub peering. A hive may run several serving nodes over one store and one Keyline graph.
- **This, over** one object that both holds data and serves it: it lets several processes open the same hive (reads across processes,
  ADR 065 §8), and moves the point where an identity enters the picture to where it is actually needed. Writes still need an identity,
  because they are signed; reads need one too, because they decrypt.
- Built: `BigHive::open` and `serve`, with the existing fixtures moved to "open, then serve".

### 2. The connection identity is the keyhive identity; a node identity is neither

- A connection is authenticated as a **keyhive identity**, per the upstream policy above. It is not the iroh endpoint key, and the
  iroh endpoint key is not a keyhive principal. A node identity is also not an **actor** identity (ADR 037, decided 2026-11-10): actors
  (docs.md "Actors") attribute writes inside a node; they are a separate record.
- The three roles that one seed used to play are now separable: which keyhive identity a connection is authenticated as; which endpoint
  carries it; which actor wrote a change.
- **This, over** treating the iroh key as identity: it is what made a second identity per node impossible and what made the transport
  observable as an identity.

### 3. One hive, one graph, N identities; keyhive per identity is secrets only

- A hive holds **one** Keyline graph and one set of CGKA operations, shared. What is per identity is the *secrets*: key pairs, content
  keys, data-encryption keys, prekey operations and pending events (each identity's secrets under its own key-encryption key). One keyhive
  driver opens an identity's keyhive individual and secrets on first use and evicts them when idle, the way Documents hydrate and evict, so
  nothing about an identity is held in memory unless it is being used. All identities share one Keyline store, one database writer and one
  transaction path. (Delegated to the lead.)
- **No document-to-identity tag.** "Which of my identities can see this document" is a Keyline query at use time (a batched
  `effective_powers`). The handle the caller acts through chooses which identity writes; any identity that can read may read. Reads need an
  identity, so `open` is identity-free and every read and write goes through an **identity-scoped handle**.
- **This, over** a hive per identity: the graph is the same graph and the certificates are public; duplicating it per identity multiplies
  storage and evaluation for no gain. It also replaces the earlier position (2026-11-26) that "a hive is an idiosyncratic view of a single
  node of a global graph", so several hives per database made no sense: the graph is shared, and the perspective is the identity.
- Built first: *serving-only* identities (a signing key and Keyline standing; no keyhive secrets, so no decryption; a principal below Read
  holds standing without joining a document's CGKA group, so a serving identity never receives content keys). **Revised 2026-11-28: identities that
  read and write are built too**, and the serving-only path is gone (was: "not built, the secret tables have no identity column, the stack has one individual per hive"). The secret
  tables lead their key with the individual and each individual's sealed values and wrapped DEKs bind it (`7bff38db`); seeds and key-encryption keys are the
  embedder's and never enter the database; `BigHive::open` opens no individual, and `register_individual`, `individuals`, and `by`/`of`/`as_` on the facade's calls
  act as one (`833fe198`). A relay is an ordinary individual that holds Relay standing, so there is no specialized relay path (the operator: "I hate that we're specializing relays").

**Built (2026-11-28, `stack/automata-72-multi-identity`): one boundary machine per individual.** The hive's key-holding agent is called an
**individual**, keyhive's own term (`IndividualId`); "identity" in this ADR means the same thing. The keyhive driver runs one Keyhive boundary machine and one
lazily opened keyhive instance *per individual*, under one loop, rather than one machine whose state is keyed by individual. The reason is that every
law of the boundary machine, its Quint model and its conformance graphs is about one keyhive instance, and each remains exactly true for an individual's own
machine. Only what spans machines is the loop's: one exclusive lock over all of them (one database writer), every instance reopened when a locked
operation fails (the instances are siblings that share the Keyline store's record of citations, which a rollback leaves wrong), and the views of other
individuals of a document that a locked operation moved evicted. The machine gained one input, `instance_lost`, which the Quint model carries (`lost`).
The alternative, a machine keyed by individual, would have changed every machine law and its model for no behaviour a loop cannot supply.

**Revised 2026-12-03 (operator): one Document machine per DOCUMENT, not per (individual, document).** Local individuals are perfectly
connected, for content and CGKA: a read names no individual and is authorized by any local individual with standing (fail-closed); a
write names its individual (signature, actor, access check) and seals with content keys any authorized sibling holds; interest names its
individual; serving stays per individual. Remotes see a perfectly connected peer, an accepted fingerprinting vector. The keyhive boundary
machine per individual (above) is unaffected. Design: `docs/scratch/big-hive-one-machine-per-document.md`; cabinet side: writes take a
mandatory drawer (nodules, drawer ledger `b54078bc9`).

### 4. A connection carries one identity; a session is (connection, local identity)

- No multi-principal connections. A session is the pair of the connection and the **local** identity it authenticates as; the remote peer
  key stays separate. Visibility in big_automata is per principal and cursors are log positions, so per-identity sessions need no server
  change (ADR 060); the client runs one driver per session and a route planner assigns each part to one identity.
- Subduction is natively one identity per session, and a second handshake on an existing QUIC connection is not possible today, so a session
  as another identity is a **new connection**, and the fork forces it to come from an endpoint of its own: `SessionPrincipal::Node` requires the handshake signer to be the endpoint's key (and fails with `PrincipalNotEndpoint` otherwise), so a connection as identity X comes from an endpoint whose key is X's. `Shared` would accept any signer, but then the remote sees one endpoint key across every identity of ours, which links them. **One iroh endpoint per identity is therefore forced**, not a preference (verified in the fork by the lead). Subduction's connection registries are keyed by (remote, local identity), because keyed by
  remote alone two sessions to one peer as different identities are indistinguishable and either could be picked for a request.
- **This, over** one session carrying a proven *set* of principals (the operator's first instinct on 2026-11-26): it would mean rewriting every
  API that takes one peer id, and a principal added mid-session is just a new session. The operator reversed himself: "one connection per
  principal is simpler".
- A **shared principal's** session opens only for a specific need (interest in a document our own identity cannot reach but the shared one
  can, toward a peer with standing on it) and closes when the need goes; it is never opened eagerly, because presenting it tells that peer we hold it.
- **Interest** is redesigned around the existing leases: the old code subscribed *every* demanded document on *every* connected peer (a bug).
  Interest stays in memory (leases plus a 30 s grace) and is re-asserted by callers after a restart; a document's interest routes only to
  sessions where both sides stand at Relay or above; for a document nobody has yet an object route stays open and the server's `Refused` drives
  backoff. There is **no durable interest table**. The session lifecycle is a state machine (`Wanted`, `Dialing`, `Open`, `Idle`, `Closed`) fed by an
  interest machine, with dial backoff and caps.

### 5. Direction: identity sits above nodes, and decides whom we connect to and where

> **Decided in direction; the operator calls this new ground and still blurry.**

- A **user** has N **nodes** (machines). Below the user, **identities are per context** (per drawer, ADR 067). It is the *identity* that decides whom
  we connect to and where; each identity gets its own connection(s). We do not put identities into one connection.
- iroh is cheap enough for many connections, so a connection per identity is affordable. The operator flags **handshake latency** as a
  concern; multiplexing can be improved later.
- This replaces the picture where the node is the unit that peers with other nodes and identities ride on it.

**Settled since the first draft:** one iroh endpoint per identity is **forced** (decision 4), so a connection per identity means an endpoint per identity, and the unlinkability goal of ADR 067 is not defeated by a shared endpoint key. The multi-identity design is `docs/scratch/big-hive-multi-identity.md` ([`big-hive-multi-identity.md`](../scratch/big-hive-multi-identity.md), now in the tree); this ADR does not restate it. Its corrections to this picture, all built (2026-11-28): a Document machine is per (individual, document), as a **view** named by a `DocId` (`833fe198`); a connection as identity B is sent, and notified of, only events about resources B has standing over (the Keyline graph is one shared copy, so serving everything the peer may see would link A and B); a shared content-key cache breaks isolation unless it is scoped per identity.

**Open questions (recorded, not answered):**

1. **Handshake latency and multiplexing.** What N identities times M peers does to connection setup, and whether the upstream peer-id *suffix* (multiple connections or roles for one identity) is the multiplexing seam. The operator flags latency as a concern and says multiplexing can be improved later.
2. **Who owns "whom to connect to, and where".** Today the hub owns session *policy* (`NeedSession`/`ReleaseSession`) and the layer above (`big_node`) owns the *mechanism* (dialing, address discovery, reporting sessions open and closed). That split was proposed and never confirmed. Under direction 5 the identity layer, not the node, decides.
3. **Binding for shared principals.** `Node` mode ties the signer to the endpoint key; `Shared` ties it only to the principal's own key, which is by design for invite keys but weaker for per-drawer identities, which should not use it. Whether some identity class (several relays of one operator) may use `Shared` is open.
4. **Lifecycle at scale.** Connections are identities times peers, each with its own endpoint; the session state machine's caps are per peer and total and were sized for one identity. The multi-identity design is comfortable at tens of identities and wants batching at hundreds.
5. **Resolution.** How an identity finds where to connect (the addressing and resolution scheme) is not decided here.
6. **The multi-identity design's own open questions for the operator** (`big-hive-multi-identity.md` section 8, thirteen): where an identity's signing seed lives; who mints and locks per-identity KEKs; one Document machine per (identity, document); sharing Keyline certificates between instances; which identity runs catch-up; relays as full identities; shared endpoints for some classes; retiring an identity; how many identities is the target. Revised 2026-11-28: the operator settled most of them (design section 8): seeds and KEKs are the embedder's and never enter the database; shared Keyline `Certificates` between instances; every individual is a full node; catch-up is not the hive's policy; plan for hundreds of individuals; one endpoint per individual. Still open there: per-view or per-document machines for documents that straddle drawers (built per view, the lead's recommendation, at the price of k-fold materialization), a signer handle for non-exportable keys, a locked individual's behaviour, retiring an individual, a gating policy hook, and shared endpoints for some class.

## Consequences

- An identity-scoped handle becomes the facade's unit; `open` remains identity-free. big_cabinet's drawers need an identity per drawer.
- Several serving nodes over one hive each need an endpoint and a handshake; a single process now holds many connections.
- The old "node key is peer key" assumptions (fifteen sites) must be revisited wherever a peer is keyed by endpoint.
- A relay or peer sees, per connection, one keyhive identity and one endpoint, and the endpoint key is that identity's own, so two identities of ours present no common endpoint key (IP address and timing remain, ADR 067).

## Deferred

- ~~Identities that read and write: multi-tenant keyhive secrets, an identity column on each secret table, a keyring entry per identity, and doc-to-acting-identity selection.~~ Built 2026-11-28 (decision 3). What remains of it is retiring an individual (dropping its secret rows, the forward-secrecy lever of ADR 067), which is undecided.
- The invite protocol and its Quint model (ADR 067).
- ~~A full serving node per identity with Hub sessions and standing keyed by (local identity, peer).~~ Built 2026-11-28: the Hub, `Sessions` and the net are keyed by (individual, peer), and a connection by (individual, peer, connection) (`0b7410e5`, `99611241`). A peer's reconnect replaces its old connection and changes nothing else; the peer goes down only when its last connection ends; `close_connection` ends exactly one connection and applies its end before it returns. Before this the Hub asserted that a peer connected twice, so one peer could reach only one individual of a hive.
- Dark nodes (nodes that run application code in an enclave) and their addressing.

## Review notes

These are critique, not decisions.

- **"Identity above nodes" and "serving-only identities" pull in different directions.** The built step is a hive serving as N identities from one process; direction 5 describes a user with N
  nodes and identities per context. How a user's identities map onto their nodes (does each node hold every identity? a subset?) is not stated anywhere.
- **The upstream policy's permissive `Connect` is a design input, not a guarantee.** It accepts any well-formed identifier so a fresh peer can fetch certificates. With a connection per identity, an
  attacker can open arbitrarily many connections with arbitrary identities; per-peer and total session caps exist only in the session machine's design, not in the connect policy.
- **`serve_relay` is gone.** The relay-specific serving node that the first serving-only-identity lane built, which the operator rejected ("I hate that we're specializing relays"), was removed in `d1848272` in favour of `BigHive::serve_as(seed)`: any identity of the hive is served by the full node. A relay is a node serving an identity that holds Relay standing. Revised 2026-11-28: `serve_as` is gone too, replaced by `BigHive::serve` over a registered individual (`833fe198`), and what a served connection sends is the intersection of the peer's events with the serving individual's own, with standing required of both ends.
- **Handshake binding is enforced for one of two modes** (open question 3). "The connection identity is the keyhive identity" holds by policy; it is an enforced transport invariant only in `Node` mode, which the per-drawer identities use because they each have an endpoint.
