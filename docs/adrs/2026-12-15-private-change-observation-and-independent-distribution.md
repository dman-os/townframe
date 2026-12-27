---
status: accepted
date: 2026-12-15
alias: ADR 082
related: [voluntary-anchors-and-drawer-reachability, realm-scoped-dialing-and-delivery-progress]
---

# Private change observation and independent distribution

**Status:** Accepted direction (operator review, 2026-12-15). The first encoding is an experiment, not a wire standard.

**Builds on:** [ADR 080: voluntary anchors](2026-12-15-voluntary-anchors-and-drawer-reachability.md) and
[ADR 081: realm-scoped dialing](2026-12-15-realm-scoped-dialing-and-delivery-progress.md).
**Evidence:** [workloads and observer model](../scratch/private-observation-ledger.md#cases-to-reason-from),
[cost calculations](../scratch/private-observation-ledger.md#a-concrete-budget-for-the-broad-set) and
[prior art](../scratch/private-observation-ledger.md#references-and-distinctions-to-retain). No benchmark results yet.

## Context and requirements

Bob follows a thousand drawers but has only two open. Keeping a live relationship for every watch pays for
mostly idle connections. Giving a provider one exact subscription list is efficient, but identifies Bob's
interests across otherwise independent realms. Polling a thousand times from the same recognizable endpoint
can disclose the same list without ever sending it in one request.

We want a less revealing way to ask **which inactive drawers might be worth contacting now?** In particular:

- A general distributor should not need drawer IDs, membership, a user's watchlist or standing to serve data.
  Knowing a private drawer ID alone must not let someone test its activity in a public feed.
- An anchor with no plaintext access to drawer contents must be able to report changes it observes. A small
  deployment needs no additional provider. Direct peers must still synchronize without publications.
- Missing, false or malicious hints may cost latency or work, never access control or eventual convergence.
- Budget idle bandwidth and wakeups explicitly. A client with no watches needs no observation traffic.
  Active work and unsent edits must not wait for a publication.

## Decision

### 1. One label per changed drawer, not per document

Suppose an anchor serves 10,000 drawers. Between 12:00 and 12:05 it sees 200 edits to 30 notes in
Alice's family drawer and one edit to a recipe in Bob's cooking drawer. Nothing else changes.
**The anchor inserts two labels into one Bloom filter** if both drawers use the same feed. It does not
insert 201 edits, 31 document IDs or either drawer's public ID.

- A **channel** (or feed) is a stream of summaries shared by many observers.
- A **window** is the time interval, here 12:00–12:05. The **summary** is what the publisher sends for that
  channel and interval. The first encoding we will try is a **Bloom filter**.
- A **label** is the private test value for one drawer in that channel and interval. See §3.
- A **watch** is a local request to check a drawer. A **hit** means “this drawer might have changed”.
  It doesn't identify a document. The client uses ordinary authorized synchronization to learn what changed.
  A hit is neither a grant nor an instruction to download the whole drawer.

```text
anchor observing changes  ── opaque change labels ──▶  publisher
                                                          │
                                           authenticated shared summary
                                                          ▼
client testing locally    ◀── same bytes for everyone ── cache or forwarder
        │
        └── possible hit or repair due ──▶ authorized reconciliation with an eligible source
```

Start with one anchor doing all three infrastructure jobs. Splitting them is optional. A publisher can build
summaries from opaque labels and a cache can redistribute them without either holding drawer content. Do not
require a global feed, customer account or per-user publication. An anchor may operate several channels.
A service document can advertise a publication domain, channel assignment, cadence and how to authenticate
the publisher. It does not change every time a summary is published. Learn the assignment through introduction
or authorized sync; querying once per watch at every boot recreates the disclosure we are trying to avoid.

### 2. What makes a drawer count as changed?

Both **document changes** and **Keyline graph changes affecting the drawer** trigger the same drawer
label. A graph change can matter even when no document changes:

| Event | Did the note itself change? | Why a watcher might need to check the drawer |
|---|---|---|
| Alice edits a note already in the drawer. | Yes | There is a newer version to fetch. |
| Alice adds an existing note to the drawer without editing it. | No | A reader can now discover the note. |
| Alice removes the note from the listing without deleting it. | No | A reader's local list may now be stale. |
| Alice grants or revokes access. | No | The authorized view may have changed. |

An anchor can recognize a new document version by a change in the stored encrypted history's tips
(the [Sedimentree heads](../../src/big_hive/sync.rs#L34)) without reading the note. Those identifiers are
**not** the labels inserted into the filter. Edits, additions, removals and changes in standing all set
one “check this drawer” flag for the appropriate audience, not one label per event.

Changing a blob reference changes a document, so the baseline needs no separate blob label. The bytes
may arrive later. A document hint is not evidence of availability; outstanding blob fetches must not
wait for another document edit.

Even if every kind of change triggers a hint, a negative doesn't prove a replica is current. The client
could have missed an earlier edit or the anchor might not have received it yet. Count an offline edit when
the anchor learns of it, not when the author wrote it. Don't count replay of the same version, a cache read
or publication of the summary itself as another edit.

- A shared document can affect multiple covered drawers. Do not publish the same recognizable label for all
  of them. A parent signal does not cover a child unless the publication explicitly covers that scope and
  the audience is entitled to know that activity. Don't propagate private child activity up every ancestor.
- A negative from A says nothing about an edit seen only by B. Combining sources requires naming which
  inputs and intervals are represented. Two addresses for one publisher are not two independent witnesses.
- A single very active Wikipedia drawer may hit every window. One label is cheap but tells a reader nothing
  about which article changed. Use live object routes or a finer authorized index where appropriate. Public
  content need not make the reading list public. Don't split authority merely to get a smaller feed.

### 3. Separate routing from the power to test activity

A channel number can be public. It is not an observation secret. The publisher must not use a drawer ID,
its public hash or a short guessable index as the test value. One candidate, not a cryptographic specification:

```text
label = PRF(secret for this anchor and drawer,
            purpose, publication domain, channel, generation, window)
```

Authorized observers can compute the same label locally. The high-entropy secret must be provisioned to
those allowed to learn this activity, including the anchor if it generates labels. A content key inaccessible
to a Relay-only anchor cannot serve that purpose. [Meta includes relays](2026-12-15-voluntary-anchors-and-drawer-reachability.md#2-the-anchor-announces-itself);
do not put a narrower secret there. Possession permits testing, not reading or writing the drawer.

Changing the window prevents simple equality of labels between windows; it **does not** exclude an ex-member
who kept the secret. When the audience shrinks, change the material for future protected windows and provide
an authorized way for remaining readers to catch up. Past disclosures cannot be undone. Define issuance,
rotation, cutover and recovery before claiming post-removal privacy. If private observation is unavailable,
report the gap and use eligible reconciliation, not a public identifier as a fallback.

### 4. Authenticate the publication, not a personalized watchlist

Bind publisher, scope, channel, generation, window boundaries, ordering, encoding parameters and payload to
the authenticated publication. Verify these against the expected offer before use. Bound accepted sizes and
work. An authenticated empty interval is distinguishable from silence. Detect missing intervals, duplicates,
rollback and unexpected generation changes. A signature establishes who issued bytes, not that the report is
complete, timely or identical for all readers. A dishonest publisher can withhold updates or issue different
views. An honest cache can still serve stale data.

Publish a change of assignment with an effective window. Allow clients following the old channel to learn of
the move, for example by overlapping publications. A client that slept through the transition must recover
through an independent contact or reconciliation. Do not require a client to know the new channel in order
to discover it.

### 5. Keep observation progress separate from sync progress

1. On starting or resuming a watch, establish an authorized baseline or arrange catch-up. A negative about
   recent changes cannot establish that the client already has older data.
2. Fetch the shared summaries, test locally and coalesce possible hits into pending checks. Record
   processed coverage only when that work survives a crash, or reprocess the summary. Keep gaps explicit;
   seeing window 43 after 41 does not fill 42. Summaries may be discarded after processing.
3. If a summary is missing, invalid or past retention, recover it or schedule bounded reconciliation for the
   affected interests. If the publisher lost its own change history, report a discontinuity rather than
   certify an empty window. A new baseline can close a gap without reconstructing lost publications.
4. Independently reconcile watched resources periodically, including after apparently valid negatives.
   No hint, including an endless stream of empty windows, postpones this backstop indefinitely. A false hit
   can cause a redundant check; it cannot advance a replay cursor, prove delivery or revive revoked access.
5. On activation, reconcile immediately and use live `big_sync`. Before returning to a watch, cover any
   interval between the live path and the next window or arrange another check. Local writes independently
   trigger dialing. Invite delivery and selective catch-up [have their own completion conditions](2026-12-15-realm-scoped-dialing-and-delivery-progress.md#5-earlier-requirements-the-policy-must-accommodate).

Eventual convergence still requires a cooperative authorized replica retaining the data, an opportunity to
connect and fair scheduling. No summary can recover the last copy from a provider refusing to serve it.

## Alternatives and costs

- **First experiment: complete Bloom filter per window.** At false-positive probability `p = 10⁻⁵`, an
  optimally sized conventional filter takes about `-ln(p) / (8 × ln(2)²) ≈ 3` bytes per distinct changed
  drawer. Size from actual cardinality or account for overflow. Never silently truncate insertions. A
  correctly built filter has no false negatives for inserted labels; that says nothing about missing inputs.
- **Control: exact lists of opaque labels.** Simpler, no filter false positives, potentially cheaper for tiny
  windows after framing. At 16 bytes per label the payload scales more steeply. Keep the client contract
  independent of either representation.
- **Fast or rolling deltas.** [Talek §7](https://arxiv.org/html/2001.08250v3#S7) uses compressed Bloom deltas
  and log sequence numbers. Re-inserting a drawer's unchanged token cannot signal its second edit. Fresh
  windows reset that test; diffing filters with fresh labels need not be cheap. Patches also require retained
  state and recovery after gaps. Defer until the simple baseline is measured.
- **Exact subscriptions or anonymous channels.** Live replay is efficient for an already disclosed target set.
  Encrypted ephemeral messages still expose [topic subscriptions](../scratch/private-observation-ledger.md#2026-12-15--what-has-to-be-live).
  Private retrieval and anonymous transport address other disclosures; neither is required to distribute
  common bytes.

### Idle budget and latency

Initial target: **five minutes from a cooperating anchor learning a covered change to online discovery**.
Include publication, distribution, polling and local scheduling. Independent five-minute publication and
poll timers can approach ten minutes together. Measure the delay, don't infer it from the interval. Report
writer offload, sleeping-client catch-up, actual retrieval and repair latency separately.

Illustration: ten selected feeds, each with 10,000 distinct changed drawers per five minutes. Count only
payloads, decimal units, no envelopes, cover traffic, follow-up reads or repair. These are estimates.

| Encoding | Per feed per window | Ten feeds per hour | Ten feeds per day |
|---|---:|---:|---:|
| Bloom, rounded to 3 bytes per drawer | 30 KB | 3.6 MB | 86.4 MB |
| Exact, 16 bytes per drawer | 160 KB | 19.2 MB | 460.8 MB |

The client pays this **even when none of its watches changed**. With 1,000 absent tests total per round,
expect about `1,000 × 288 × 10⁻⁵ = 2.88` false hits per day, not necessarily that many new connections.
Processing one complete feed at a time need not retain a day's filters. Count local watches, coverage, gaps
and pending work separately. Shorter windows repeat hot drawers, increase wakeups and multiply false hits.

Shard by observed activity, not merely stored drawer count. Savings depend on the sum of changes in channels
actually downloaded. Fetching every shard saves no membership payload. Narrow or distinctive selections can
fingerprint a reader. Don't ask customers to submit their private sets to improve clustering.

## Consequences and evidence required

The anchor knows the mapping for labels it generates. A separate builder can learn source, timing and volume;
a cache can learn client addresses, requested channels and timing. Neither needs the watchlist. A common
fetch hides local tests, not authenticated follow-up reads, provisioning, correlated endpoint keys or the
full repair cycle. A malicious service can exploit personalized assignments or collusion. Do not count
false positives as cover traffic or describe this as anonymous synchronization.

Compare clients with different watches fetching identical publications at idle, after one relevant change
and through independent repair. Record what each observer can join. Measure bytes, requests, authentication,
CPU, peak memory, wakeups and cold dials with no watches, empty feeds, irrelevant activity and real hits.
Exercise concentrated and scattered interests, one hot drawer, interrupted publication, a censored hint,
revocation, channel migration, offline return beyond retention and independent anchors. Include direct peers
with no feed. Use [K1–K6](2026-11-25-node-relationships-drawer-roles-and-the-default-topology.md#L36) to decide
whether to keep, tune or replace the encoding. Key distribution, exact change classes, wire format, retention,
repair cadence, faster background notifications and cross-provider aggregation remain open.
