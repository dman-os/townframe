---
status: accepted
date: 2026-12-02
alias: ADR 075
amends: [open-versus-serve-and-identity-above-nodes, default-privacy-identity-per-drawer]
---

# One iroh endpoint per node, shared by its serving identities

**Status:** Accepted (operator, 2026-12-02).

**Evidence:** [Decision C95](../scratch/big-hive-remaining-work.md), [endpoint ownership and lifecycle](../../src/big_hive_iroh/lib.rs), [routing and session binding](../../src/big_hive_iroh/route.rs).

**Amends:** [ADR 066, decision 4](2026-11-28-open-versus-serve-and-identity-above-nodes.md) (an endpoint per individual is no longer required) and [ADR 067](2026-11-28-default-privacy-identity-per-drawer.md) (limits of unlinkability at the transport).

## Context

A node can serve several individuals. Each has a signing identity, a Keyline view of what it may serve, and subduction sessions with particular peers. Previously the QUIC endpoint key identified an individual, so the embedder had to bring up another endpoint to serve another identity. A node needs a stable contact address of its own. The problem is not just delivering an incoming connection to the right individual: part-store XRPC arrives on a *different* QUIC connection and must still act for the right pair.

## Considered options

- **Keep a separate endpoint per individual.** A peer cannot correlate individuals by endpoint key, and endpoint identity alone can select the serving node. The cost is an endpoint and router per identity. Keep this arrangement available where transport unlinkability matters, not as a requirement of adding a drawer identity.
- **Share an endpoint and route by subduction identity (chosen).** This lets the node keep its address as individuals come and go. It costs a bounded read before authentication, explicit session binding for XRPC, and the loss of transport unlinkability for individuals served together. Treating the shared endpoint key itself as the principal would give one hosted identity the standing of another; it is not an authorization rule.

## Decision

1. The embedder owns the endpoint, its router, and a persistent **node** key in its secrets. `IrohHive` borrows the endpoint through a cloned handle and registers handlers; adding or removing an individual's `ServingNode` does not change the node's key. A dial names both the node's address and the remote individual.
2. On accept, use the audience of the dialer's first signed challenge only to select a serving node. Limit the frame size, time to open the stream and send the frame, and number of pending reads. Replay the frame into the selected node's ordinary handshake: that handshake verifies the signature, audience, clock drift and nonce. The unverified routing hint grants nothing.
3. Part-store XRPC on the HTTP ALPN names the sender (`x-hive-as`) and recipient (`x-hive-to`). Admit it only for a live subduction session for **that pair on that remote endpoint**. An exact pair with a handshake in flight may wait a bounded time for its result; pending is not permission. An unknown pair is refused. Ending the last live session ends the binding. Admission establishes who is asking, not which parts that individual can read.

## Consequences

Nodules owns node-key persistence, boot and router shutdown. The automata adapter owns routing and session binding, not node secrets. The [two-individual iroh test](../../src/big_hive_iroh/e2e.rs) exercises different identities syncing through one endpoint; [binding tests](../../src/big_hive_iroh/route.rs) distinguish a request that waits for the handshake from one entitled to proceed.

A peer that contacts two individuals on this endpoint can tell they are co-hosted: the QUIC key is the same. Separate drawer signers still prevent one identity's authority from being substituted for another's, but cannot hide that transport fact. Where it is unacceptable, serve the individual on a distinct endpoint with its own `IrohHive` (C64); there is no automatic unlinkability guarantee.
