---
status: proposed
date: 2026-12-29
related: [replication-progress-and-remote-holdings, realm-scoped-dialing-and-delivery-progress, private-change-observation-and-independent-distribution, dialer-demand-contacts-and-scheduling-policy, key-dids-and-a-referenced-profile-document]
---

# Document freshness and the last full sync

**Status:** Proposed (2026-12-29). The shape was settled with the operator on 2026-12-28 (the
freshness row of `docs/scratch/nodule-runtime-ledger.md`); nothing here is built yet. Builds on
[replication progress and remote holdings](2026-12-21-replication-progress-and-remote-holdings.md)
(ADR 084), which answers the writer's question; this record answers the reader's, and says how a node
treats a document it lists but does not mirror.

## Context

A node holds documents that arrive by different roads. Some are mirrored: their parts are in the
node's interests and a cursor tracks them. Some are listed but not mirrored: the node knows they
exist and passes their changes without downloading. Some, like another member's profile read through
a shared reader, sit outside every part the node syncs and have no cursor to speak for them.

A person looking at a document asks two things. **Is what I am looking at current?** and **did my
edit get out?** Today neither has an answer. `Synced` is an in-memory fact
(`src/big_automata/driver/facts.rs`); the stored peer cursor has no time and is keyed by the remote
only (`src/big_automata_sqlite/cursors.rs`), so a restart forgets when a round last finished and two
local identities sharing a store cannot tell their progress apart. Opening a document pulls it on
every open connection whether or not the node wants a copy.

The forces: no version list per connection, and no record per document per anchor. A node with a
thousand listed documents and a handful of anchors must not pay a thousand markers per anchor. A
micro that opens a document needs a real "refresh finished" signal, not a guess. Garbage collection
and the Dialer must compose with whatever is chosen, not be worked around.

## Considered options

- **Full version tags per connection.** Each connection exchanges what it holds, per document.
  Rejected: the cost grows with holdings times connections, it restates what cursors already carry,
  and a listed-but-unmirrored document has no local version to report.
- **A marker per document per anchor** ("seen at anchor A at time t"). Rejected: quadratic in
  documents times anchors, most entries never read. Freshness is a fact about an anchor's stream,
  not about each document in it.
- **One scalar per drawer.** Already weighed in ADR 084: independent histories and holes do not
  share an order, so a single number cannot say what is current.
- **Three small facts and a progress read (chosen).** One tag per document, one record per anchor
  and local identity, the last editor already in `dmeta`, and ADR 084's status read for the writer.
  Cost grows with documents plus anchors, not their product.

## Decision

1. **Two questions, answered from different sides.** "Is this current" is answered locally from
   stored facts. "Did my edit get out" is asked of the anchor through ADR 084's status read: how far
   has it processed our part, and is this edit below that position. A position proves neither
   attachments nor full history; ADR 084's coverage check does.
2. **One latest-content-source tag per document.** It names the anchor the document's latest content
   came from. It says where we got it, not where the newest edit would be; a document whose editors
   publish through another anchor is as stale as its tag until content arrives from that one.
3. **One last-full-sync record per anchor and local identity.** When a sync round with an anchor
   finishes, write down the time. The in-memory `Synced` fact is not enough and the stored cursor has
   no time. The local identity joins the peer-cursor key, so two identities on one store keep
   separate progress.
4. **A document is as fresh as the last full sync with the anchor its editors publish through.**
   `dmeta` shows who edited it last. The times in `dmeta` are the editor's claim and are not signed:
   show them, never order by them.
5. **Documents outside any part we sync** are covered by the same record for the reader's part at its
   anchor. A profile read through a shared reader is as fresh as that reader's last full sync, and
   "refresh finished" is that round completing.
6. **Listed but not mirrored.** The cursor may pass a change to such a document without downloading
   it, provided the document is marked stale in the same transaction. Opening it then fetches only
   if it is marked. Declining to mirror also stops the automatic pull on every open connection.
7. **Clients ask for a document and how current it must be.** They never name an anchor or say what
   to mirror. `getDocAvailability` (`src/big_cabinet_core/doc/availability.rs`) is the read to
   extend, apart from the data polls.

## Consequences

- One record per anchor per identity and one tag per document: the cost is documents plus anchors,
  not their product, and a thousand listed drawers stay cheap.
- The staleness mark and the cursor advance commit together, so a crash cannot leave a passed change
  unmarked; opening a stale document fetches, opening a current one does not.
- Must be built: the last-full-sync write at the end of a round, the local identity in the cursor
  key, the staleness mark with fetch-on-open, and stopping the automatic pull for unmirrored
  documents. The freshness read extends `getDocAvailability`.
- "Did my edit get out" proves position only. A writer who needs attachments or full history still
  asks ADR 084's coverage check; this record does not weaken it.
- A refresh is a demand the Dialer owns (ADR 083); freshness adds no dial loop of its own.

## Deferred

- Removing old copies of documents that stopped being mirrored is not built. The staleness mark is
  where collection will hook in; tracked in the ledger.
- The move of the Dialer into `src/big_node_core` beside `Peers` is its own ledger row; this record
  assumes it, and does not depend on its order.