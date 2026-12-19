# big_hive: known problems

Status: Living list of the hard problems in big_hive's design that are known but unsolved: races, holes and accepted trade-offs. One entry per problem, with where it bites, what we do today and what would close it.
Owner: the automata lane.
Updated: 2026-11-28
Scope: big_hive, its keyhive and subduction forks, and the parts of Keyline it relies on.

This is not a bug tracker. A bug that has a fix goes to the lane that fixes it. A problem stays here while closing it needs a design decision, an upstream change or an accepted trade-off.

## The model these problems live in

big_hive is eventually consistent over the automerge graph. Bytes are always stored and relayed. What a replica *applies* is decided by what it can verify about each change's author with the Keyline state it holds. Where it can't verify a change, it stops traversing the graph there: the change and everything built on it wait. So nothing inadmissible is read, and nothing is corrupted. The cost is that admission can lag, and that a revocation can retract writes later. That is part of the domain. The proposed Automerge masking feature works the same way.

The frontier object is local only: it is never replicated. It keeps local consumers live across this churn, because they follow what this replica has materialized.

## Authorization of writes

### P1. Readers and relays can write

- **Problem:** nothing checks a remote commit's author. A member with only Read or Relay produces a commit, and peers apply it. Subduction's `authorize_put` checks the requestor, not the author. automerge-repo-keyhive checks the author's *current* Edit (`automerge-repo-keyhive.ts:439`), but replicas then diverge on revocation order.
- **Accepted rule (2026-11-28):** at materialization, apply a change only if its author *ever* held Edit over the document. That is Keyline's monotone positive power. A change that fails waits with its descendants, and is re-evaluated when Keyline changes locally, not on a sync round. This is robust to races: a late grant only delays.
- **Still open:** a revoked editor's later writes pass this check. See P2.

### P2. The `retain` watermark hole

Keyline's answer to writes after a revocation is the `retain` map (`design/keyline/README.md:255-261`, `threat_model.md:95-100`, T5). Each revocation signs, per document, the content heads its issuer had seen. Content by the revoked key that does not causally precede those heads came after the revocation, and the content layer rejects it. The holes:

- **Documents the revoker never held, or that join a role after the revocation,** have no entry (`README.md:580`). A role revocation can't name what its issuer can't see, so for those documents the revoked key's later writes are not caught.
- **A role revocation names every document it can affect.** The certificate grows with the role's documents, and the revoker must hold current heads for each.
- **The revoker is powerful:** naming early heads erases a revoked writer's legitimate history. That is the whiteout trade, accepted by the operator.
- **Backdating:** keyhive can't distinguish a late, genuinely old operation from a backdated one (T5:100). The watermark rejects both if the revoker hadn't seen them.
- **Concurrent revocations** carrying different watermarks: how they combine is open (`README.md:585`).
- **Rematerialization:** a revocation arriving after we've applied the revoked key's writes outside the watermark forces rebuilding the document without them, until Automerge masking exists.
- **Bug, being fixed:** big_hive never calls `set_content_heads`, so every revocation we sign carries an empty watermark.

### P3. Keyhive fork gaps

- **G1, a revoked member can re-seat a key** (`threat_model.md:170`). CGKA authorization reads the positive graph, which ignores revocations, so a revoked member can delegate to a fresh key and sign an add that cites it.
- **G4, only the revoker's replica removes a revoked reader from the tree** (`threat_model.md:182`).
- **CGKA citations carry no authority** (`design/keyline/README.md:101`): there is no causal claim anyone verifies. So "power as of an epoch" can't be derived from them.
- **A Read→Edit upgrade issues no CGKA operation** (`keyhive.rs:964-990`): membership is by reader set, so an upgrade leaves the epoch unchanged.

## Races and liveness

### P4. A concurrent epoch versus an invite (GAP4)

An epoch concurrent with an invitation is not covered by the invitation's wrapping, so the invitee can't read changes encrypted under it. The planned answer is a write-path checkpoint (`big-hive-design.md:185`). Unbuilt.

### P5. The frontier carries no epoch (GAP6)

The frontier row should carry the keyhive epoch it was materialized at, so consumers can tell a stale read. Unbuilt.

### P6. Big sync versus keyhive membership

A document task can be scheduled before the local keyhive has pulled the membership that admits it. Rescheduling is the mechanism (AGENTS.md, "big_sync ↔ keyhive racing"). If a document never admits, the keyhive pull failed. Not a problem in itself, but it is where diagnosis starts.

### P7. Star topology convergence

Edit spokes connected only through a hub don't always converge (lane 70 is pinning it). Sync is two-way, so this must converge. It is a bug, recorded here until its cause is known.

### P8. Outbox writer deadlock (fixed) and the seed-2 hang (open)

The stress lane found the outbox driver holding the database's single writer while a cursor write waited on it (`1af9373a`, fixed and pinned). A second hang at seed 2 ("the hung write") is unexplained.

## Identities

### P9. One peer, one of our identities

The Hub asserts "a peer connected twice", so one peer can reach only one of a hive's serving identities. This must be keyed by (local identity, peer) for multi-identity.

### P10. Per-drawer identities don't hide you from your relay

Your relay sees all your drawers: it bills you for them. Other relays and other members don't. A personal relay per context is too expensive, so this stays.

## Privacy trade-offs we accept

- **No forward secrecy:** causal encryption carries ancestors' keys. Closing it needs deleting leaf secrets per retention policy.
- **Relays see the Keyline graph,** each commit's signer, and fetch patterns.
- **IP addresses are visible** without a transport layer like Tor.
