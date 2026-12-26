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

### P1. Readers and relays can write (resolved)

- **Problem was:** nothing checked a remote commit's author. A member with only Read or Relay produced a commit, and peers applied it. Subduction's `authorize_put` checks the requestor, not the author. automerge-repo-keyhive checks the author's *current* Edit (`automerge-repo-keyhive.ts:439`), but replicas then diverge on revocation order.
- **Fixed in `245c3b7f`** (ADR 070): at materialization, apply a change only if its author *ever* held Edit over the document. That is Keyline's monotone positive power. A change that fails waits with its descendants, and is re-evaluated when Keyline changes locally, not on a sync round. This is robust to races: a late grant only delays.
- **Revoked editors:** their later writes are cut by the revocation's watermark, enforced when materializing (ADR 070 decision 5). See P2 for the holes that remain.

### P2. The `retain` watermark: enforced, with residual holes

Keyline supplies the signed `retain` map (`design/keyline/README.md:255-261`, `threat_model.md:95-100`, T5). For each affected document it holds with heads set, Keyhive records the heads the application supplied. A write outside that history is not necessarily later in real time: it could be concurrent or offline. Our materializer withholds it because it cannot tell the difference.

**Materialization, 2026-12-12** (ADR 070 decision 5; tests in `e2e/authors.rs` and `e2e/test2/revocation.rs`). A former editor's change must precede or equal the retained heads of **every applicable removal**. Follow Edit paths through groups and through the people who issued grants, including a revoked administrator. A resignation or a signer administering a node on the Edit path to the issuer can cut that path. A stranger's signature does not count. Concurrent cuts intersect. A genuine Edit re-grant can heal a cut. A present empty watermark keeps nothing. A missing watermark on an applicable path also withholds the changes. Bytes stay stored for a possible re-grant. A later cut can force a live document to rebuild.

**Independent document grant.** A group removal may predate the document or the document's sharing with the group. For a loose commit, look at the signed ciphertext's encryption origin and the verified certificates cited in its history. Evaluate the **commit signer** with Keyline, not the key update's issuer. An independent direct document cut must explicitly retain the change. An origin witnessing the old removal and the independent grant can separate the episodes. A pre-share edit needs a positive direct Edit witness; a Read-to-Edit upgrade may share a reader epoch, so it needs the old removal witnessed and a direct Edit grant still effective after applying the cited cuts. The citations are not an exhaustive log of grant timing. These checks cannot recover exact timing if no membership change recorded it. No such exception for a fragment: the envelope cannot vouch for the edits it absorbed. Missing origin evidence withholds, and no exception widens any named cut.

**Proposal, 2026-12-12: late watermark stamping (not implemented).** When a Keyline revocation omits the document, the online member who signs the corresponding CGKA `Remove` could include a signed fallback naming the revocation, document and content heads it has applied. Never replace a present `retain[doc]`, even `Some([])` (retain nothing). A missing fallback still fails closed. This would trust what the remover applied, potentially including writes the revoker never saw. The stamp would not grant authority or amend the Keyline certificate. Before changing the wire format, settle who may stamp, how concurrent stamps combine, and what to do when no reader leaves the encryption group and no `Remove` is issued.

The residual holes:

- **A role revocation can be large and still incomplete.** The certificate grows with the affected documents whose heads are known. For an applicable cut on a document it omits, our fail-closed policy can hide the revoked author's entire contribution. Keyline leaves that policy open (P3).
- **The revoker is powerful:** naming early heads hides a revoked writer's legitimate history, and so does an honest revocation that had not yet seen an offline write (`an_offline_write_made_under_edit_is_withheld_by_a_downgrade_that_arrives_after_it`).
- **Backdating:** keyhive can't distinguish a late, genuinely old operation from a backdated one (T5:100). The watermark rejects both if the revoker hadn't seen them.
- **Fragmentation leaks into the verdict.** A covering fragment can replace loose commits (`sedimentree/write.rs::minimal`). The ciphertext index keeps the boundary and short checkpoints, not internal parent edges. `Admission::resolve` recognizes an interior watermark but walks to the boundary (possibly including dependencies of other branches); it does not admit the fragment's later head. For A → B → C by a cut writer, keep through B: a replica with loose commits can show A and B; one with only the fragment headed at C can withhold all three. Admitting the whole fragment would wrongly include C. See `backend/tests/watermark_resolution.rs`.
  - **The history is not gone.** The decrypted Automerge bundle includes the changes and dependencies (`document/pump.rs::bundle`, `Bundle::to_changes`). Today's `backend.rs` filters sealed items *before* opening the bundle. A reader can in principle recover the exact graph inside the bundle; this does **not** by itself require a new Sedimentree format. A relay cannot do that from ciphertext alone.
  - **Proving authorship is separate.** Our unsigned Automerge changes do not replace the absorbed loose commits' signatures or attest their original encryption keys. A fragment can contain several writers. Never assign its signer's rights or origin to each member. Investigate [Automerge attestation #1742](https://github.com/automerge/automerge/pull/1742) (signature frontiers per actor/author), [write frontiers #1581](https://github.com/automerge/automerge/pull/1581) and [partial frontiers #1595](https://github.com/automerge/automerge/pull/1595) before proposing a fork. Verify support for existing unsigned history, missing dependencies, mixed authors, and per-write origin evidence separately. Masking changes what is shown, not what authority or cutoff to trust.
- **A re-granted author revoked again** keeps what it wrote under the second grant when the re-grant is a heal of a revoked delegation: `Routes::qualifying` skips the old delegation's cuts only when a positive Edit re-grant for the same subject and audience cites a covering revocation. A Read grant or a stranger's revocation cannot do that. One such citation answers all cuts of that delegation, per Keyline README, "The `citation` Field", rule 3: "When several revocations name the same delegation, any of them serves." The hash links order the episodes (a heal's `citation` names a revocation by digest, a revocation names the delegation it revokes by digest) without giving `citation` semantics in authority evaluation (rule 2, "No semantics, ever", binds that evaluation, not this layer). keyhive's grant path heals the identical delegation through `Keyhive::unrevoked` (`implementation.md:580`: `add_member` "signs a `Delegation` ... and inserts it", one delegation), and an Admin `revoke_member` revokes every delegation to the member, live or not (`implementation.md:581`; `:253`/`:570`, `delegations_to` "names dead delegations as well as live ones"), so a member cut and healed repeatedly is re-revoked through the first delegation again each round, by revocations no heal names. Rule 3 is what makes the one citation answer all of them. Pinned by the hand-built law `a_heal_citing_one_revocation_answers_every_revocation_of_that_delegation` in `e2e/authors.rs` (it fails without the rule 3 verdict). Over two real hives by `content::a_writer_revoked_and_healed_twice_keeps_every_episode` (three episodes, the third's writes kept). That needs keyhive's grant path to cite a revocation of the NEWEST delegation: `Keyhive::unrevoked` used to cite `revocations_of(..).first()`, a `BTreeSet` ordered by digest, so after an Admin round it could cite the first delegation's own second revocation, fork the lineage and leave the heal's delegation unhealed (the third episode was kept in about 2 runs in 10). The fork (`townframe/heal-newest`) now follows a revocation whose re-issue it already holds, i.e. the chain of heals, which keeps the choice deterministic and one delegation per grant. A heal never exempts the revocation that comes after it: `a_final_revocation_after_a_heal_still_withholds_what_follows_its_watermark`. The restriction to the revoked delegation's own audience stays: a delegation to another audience that cites a revocation heals nobody here. What stays fail-closed, as documented residuals: (1) a re-grant that is not a heal (another granter, or another power, hence a different delegation) leaves the earlier revocations reaching the author, keyline has no order to separate them, and the later episode is withheld, already once the re-grant is made (`content::a_regrant_at_another_power_withholds_the_second_episode_until_a_heal`, `an_uncited_regrant_is_judged_by_both_revocations_and_fails_closed`); (2) an Admin cut through several delegations is healed one delegation at a time (`content::a_revocation_through_two_delegations_withholds_the_second_episode_until_a_heal`). Writes in these cases are withheld, not lost: a later heal at each power that cut the author, so that no revocation reaches it uncited, re-admits them. Both go to the keyhive authors with the watermark question: a re-grant that cites every revocation that cut the member (we tried one delegation per revocation in a fork, `keyline/regrant-cites-all`, left unpinned because it contradicts `implementation.md:580`) or a revocation order keyline can use.
- **Rematerialization is whole:** a retraction rebuilds the Document from storage (until Automerge masking exists), and every keyhive move costs a closure read per live document, since the machine cannot tell which moves are revocations.
- **The audit is the Document machine's** (`Command::Audit`, answered by `Document::audited`; law 16 and `//!` of `document.rs`; `spec/document.qnt` models the question, the answer `clean`/`retracted` as the environment's free choice, and the rebuild). The machine asks once per keyhive move of a live document and rebuilds on a `true` answer; the driver only runs `Backend::retracted`. The model has no Keyline: whether a change stands is the backend's, pinned by `e2e/authors.rs`. Old `big_repo` never re-judged applied content, so there was no counterpart to port.
- **Applied heads.** The executor records local changes with the commit. The document driver also records changes applied from storage before a read or notification can expose them, waiting for any in-flight write to settle. Publishing a frontier neither supplies nor replaces these heads: a publication may lag a newer read, and a document outside the publication scope may never publish. Keyhive gets the persisted heads before it signs a revocation.

### P3. Keyhive fork gaps

- **G1, a revoked member can re-seat a key** (`threat_model.md:170`). CGKA authorization reads the positive graph, which ignores revocations, so a revoked member can delegate to a fresh key and sign an add that cites it.
- **G3, a relay can evict members from a document's CGKA group** (`threat_model.md`, G3, named in A1's mitigations). Any principal with positive standing over the document, a `Relay` included, can sign a delegation to a reader, revoke it, and cite that revocation to remove the reader from the tree, though Keyline still says they read. Removing the document's creator empties the tree. It is denial of service, not disclosure: the evicted reader loses new content. Open in the fork.
- **G4, only the revoker's replica removes a revoked reader from the tree** (`threat_model.md:182`).

#### Whiteout and missing Edit history — upstream discussion, 2026-12-13

**No new trust rule approved.** The [Keyline open questions](https://github.com/inkandswitch/keyhive/blob/86f7bf1b7cfde234dedbf7dfc3902334c6b0ac38/design/keyline/README.md#open-questions) explicitly leave the meaning of a watermark, omitted subjects and concurrent cuts unresolved. [Implementation, `retain`](https://github.com/inkandswitch/keyhive/blob/86f7bf1b7cfde234dedbf7dfc3902334c6b0ac38/design/keyline/implementation.md#retain) distinguishes late sharing from partial visibility: both can omit a document. An empty **map** is incomplete, not an instruction to erase everything. Our policy for a **present** document with an empty head set is different: retain nothing. See P2 for the current local verdict.

- **An encryption key does not date Edit.** Keyline delegation `citation` is ignored by authority evaluation. BeeKEM membership citations are different: [#302](https://github.com/inkandswitch/keyhive/pull/302) accumulates certificate sets along operation ancestry and [#303](https://github.com/inkandswitch/keyhive/pull/303) checks operations against them. But [Add/Remove cite; Update cites nothing](https://github.com/inkandswitch/keyhive/blob/86f7bf1b7cfde234dedbf7dfc3902334c6b0ac38/beekem/src/operation.rs#L288-L333). Read → Edit → Read can leave the same readers throughout. The same key may cover all three periods. A later membership operation may cite the grant, but its absence earlier proves neither that the writer lacked Edit nor that it held it. An explicit direct watermark still works without a rotation. The ambiguity matters when separating independent grants from silent group cuts; it is not a reason to erase every ordinary upgrade.
- **Ask upstream:** what authenticated evidence binds an individual change to its writer's Edit grant when no reader changes? Could Hive bind a verified grant reference to the signed write or advance a witness on authority-only transitions? Merely allowing Update to cite certificates would not force a writer to use a fresh key or disclose a cut. [Threat model T2/T5](https://github.com/inkandswitch/keyhive/blob/86f7bf1b7cfde234dedbf7dfc3902334c6b0ac38/design/threat_model.md#t5-back-dating) leaves writer checks to the CRDT and cannot distinguish a late offline write from a backdated one.
- **What Repo v3 does.** At [#790, `LocalKeyhive.revokeMember`](https://github.com/automerge/automerge-repo/blob/cc15c298d24992bbaf55d6732e145efaffbe1adb/packages/automerge-repo-keyhive/src/LocalKeyhive.ts#L139-L160), revoking a document samples it; revoking a group tries each reachable document. It sets [local Subduction stored heads](https://github.com/automerge/automerge-repo/blob/cc15c298d24992bbaf55d6732e145efaffbe1adb/packages/automerge-repo-keyhive/src/KeyhiveBackend.ts#L152-L153) before signing. This is not a remote fetch or a proof of which writer had Edit. The adapter's membership tests inspect recorded heads; we did not find an implementation there that turns them into per-author visibility decisions.

#### Missing trees and late watermarking — proposals only, pending upstream

1. **Before signing:** optionally refresh missing trees from available authorized peers, including a relay. `big_hive/sync.rs` already advertises the stored ciphertext heads per replicated tree (`SedimentreeStore::head_payloads`); a direct tree exchange can work too. A relay need not hold every document or be current. Use its payload to discover missing data, not as a trusted statement of applied history. Verify and apply before signing under today's policy. A revoker unable to read a document cannot do this by fetching more ciphertext. Bound the wait: a partition or withholding peer must not veto urgent removal. Do not grant new read access to solve this.
2. **After signing:** discuss the P2 late stamp for omitted documents only. Bind the witness signature to the exact revocation, document and applied heads. The online CGKA remover could witness, not amend the revocation. What makes it trustworthy? What if no Remove occurs? Explicit entries, including empty ones, must win. No fallback is implemented.
3. **Byzantine fault tolerance on sparse links:** a relay can forward signed observations without voting. Count distinct eligible signers, not paths or devices. Specify the witness roster at the cut, fault bound, what honest signers check and sign once, equivocation handling and how a decision becomes final. For example, with a fixed 3f+1 independent witnesses and at most f Byzantine, two sets of 2f+1 signatures on competing statements overlap in at least one honest witness. This only prevents conflicting certificates if honest witnesses never sign both; it neither proves completeness nor makes different honest heads agree. A partition or malicious sole bridge can prevent a quorum. Keep revocation effective independently of progress on historical retention. Test withheld, replayed and conflicting stamps across a relay, delayed reconciliation, and no reader change. Neither trusting one peer nor simply intersecting arbitrary observations is BFT.

## Races and liveness

### P4. A concurrent epoch versus an invite (GAP4)

An epoch concurrent with an invitation is not covered by the invitation's wrapping, so the invitee can't read changes encrypted under it until a member who holds both writes again (an update after both wraps the earlier secret, and a write names its predecessors' keys).

Closed (lane 84) by a checkpoint: a commit under the current epoch whose parents are the covered heads, its id a hash of the group's operation heads and what it covers, its plaintext a marker Automerge never sees (`cipher::checkpoint_of`, `translate::checkpoint`, `translate::materialize`). Any write by a member that holds both the epoch and the add closes the gap (its rotation follows both, wrapping the old secret for the whole tree, and its envelope names its predecessors' keys); the checkpoint is that write when nobody else is writing.

**Where the decision lives (lane 95).** The Document machine owns *when the question is asked* (`Command::Cover`, answered by `Document::covered`; law 15 and `//!` of `document.rs`): the document is live, readable, in the heads scope, up to date (not behind, not blocked on keys) with no write in flight, and has not asked about the revision it applied under the current keys. It asks once per applied revision and once per `epoch_moved` (a membership change alters the rule's answer with no commit to show for it, as old big_repo's per-epoch worker did). The cipher owns the rule (`Cipher::checkpoint`, `uncovered_heads` over keyhive's operation graph), and the Document driver executes: it reads the tree's heads with their ciphertexts, asks, and writes the commit (`document/driver.rs`, `cover`). The driver keeps no checkpoint state and there is no config flag. The checkpoint commit is a revision of the tree, so the machine asks once more after it is written and the cipher answers none. The Quint model carries the trigger (`cov`, `coverDue`, `s15`) with the question answered in the step that asks it; it has no operation graph (so no checkpoint is ever due) and no scope.

**Scope (wired, lane 95).** The checkpoint rides the *heads* scope (`Config::heads_scope`, `BigHive::set_heads_scope`, `Document::heads_moved`); there is no second cell. Old big_repo had `causal_checkpoint_group_scope` because a worker wrote checkpoints for every document it could write; here the machine already takes the heads scope as an input, so a document out of it is never asked about and a relay that narrowed its scope writes no checkpoint for the rest. A document that enters the scope is asked as for any new revision. A separate checkpoint scope would be a second flag on the machine and a second cell; nothing asks for one (`scope.rs` records this).

**Conformance (lane 95).** The conformance fake's GAP4 shape was hand-made (a blob with a header naming an epoch the CGKA group has no secret for, closed for ever). Real keyhive's shape (an editor's rotation concurrent with the grant, `keys.rs`) is closed by *any* later write that follows both once the node is sent its update, named by a descendant or not, so `conformance/foreign.rs` now builds the real shape (an editor peer) and the fake models it (`closes_the_gap`): the two agree on the scenarios, including the new one where nothing is written after the grant and the content stays closed.

A reader or relay cannot write a checkpoint, so a new reader stays stuck until an editor that holds the heads is online (as in old big_repo). The rule is conservative (removals are ignored), so a checkpoint may be written that nobody needed; it is asked once per applied revision and epoch move.

### P5. The frontier carries no epoch (GAP6) (fixed, lane 119)

The frontier row carries the keyhive epoch it was materialized at (`kh_doc_epoch`), and an epoch move with unchanged heads publishes a new row, so a walker over the frontier sees an access change as old big_repo's `causal_epoch` showed it. Mechanism: `big_hive::document` ("The frontier's epoch"); ADR 063 section 4. big_cabinet's datum-set index still follows big_repo's `causal_epoch` and moves to `Frontier::epoch` with its walker port. Not modelled in the Quint spec (it has no epoch value).

### P6. Big sync versus keyhive membership

A document task can be scheduled before the local keyhive has pulled the membership that admits it. Rescheduling is the mechanism (AGENTS.md, "big_sync ↔ keyhive racing"). If a document never admits, the keyhive pull failed. Not a problem in itself, but it is where diagnosis starts.

The opposite ordering matters too. The relay can store and forward two commits before receiving the writer's public key update. In heavy seed `0x4ea7`, d7 crossed 2 → 3 → 0, then 2–3 disconnected. The new route from 2 through 1 could not carry d7: node 1 had no standing there. Node 0 held all four loose commits but opened only two, reporting both missing origins as unknown. Matching ciphertext heads do not prove that a reader can apply them.

`a_relay_can_forward_a_tree_before_its_key_update_and_heal_it_later` isolates that ordering. Reconnecting the writer through the relay delivers the public update, opens both changes without advancing the tree, and gives the relay no plaintext. The heavy run now settles twice through the relay (three spokes), then over the full mesh. The random-chain tests remain. No retry or timeout change can deliver a key operation through a non-member.

### P7. Star topology convergence (resolved)

Edit spokes connected only through a hub did not always converge. The cause was the outbox writer deadlock (P8): the every-spoke-writes star test failed 6 of 20 runs on `dd8046fa` and passed 20 of 20 once the outbox fixes (`1af9373a` and `22af4b9e`, cherry-picked as `2a6f3e5b` and `8ee2e205`) were applied. The test is pinned by `009d7484` and `cecc72d0` on `stack/automata-70-star-converge`.

### P8. Outbox writer deadlock (fixed) and the seed-2 hang (open)

The stress lane found the outbox driver holding the database's single writer while a cursor write waited on it (`2a6f3e5b`, fixed and pinned). Its fix exposed a panic in the same path, where a cancel indexed a call whose abort handle had been forgotten (`8ee2e205`, fixed and pinned). A second hang at seed 2 ("the hung write") is unexplained.

### P15. An offline provider keeps its heads in a want

A want names the heads of every provider present (`big_hive::sync`, per-provider identity), so a provider that is merely offline, not refused, keeps its heads in the want and the want retries on its backoff until that provider returns or refuses.

## Identities

### P9. One peer, one of our identities (fixed in the multi-individual work)

The Hub used to assert "a peer connected twice", so one peer could reach only one of a hive's serving individuals. Connections, rounds and sessions are now keyed by (peer, principal), `Sessions` and the Hub keep one default session and one keyhive round per connection, and a peer that connects to two individuals of one hive holds two independent connections (laws: `Sessions` P9 test, Hub `p9_...` test, and the e2e of the two-individual scene).

### P9a. The serving gates have no e2e observable

`ops::serve` intersects what a keyhive round sends with the serving individual's own events, and `Hive::eligible` also requires the serving individual's standing. Both are covered by a driver-level test that was checked by mutation (it fails with either gate disabled), but nothing observes the gate from a peer: an e2e where a peer connected as individual B never receives an event about a document only individual A can see, checked by the relay-observer scan. A version written over the wire passed with both gates off (the peer learned the same events through its own standing), so it was deleted as vacuous; a useful one needs an observer that sees what crosses the connection.


### P10. Per-drawer identities don't hide you from your relay

Your relay sees all your drawers: it bills you for them. Other relays and other members don't. A personal relay per context is too expensive, so this stays.

## Privacy trade-offs we accept

- **No forward secrecy:** causal encryption carries ancestors' keys. Closing it needs deleting leaf secrets per retention policy.
- **Relays see the Keyline graph,** each commit's signer, and fetch patterns.
- **IP addresses are visible** without a transport layer like Tor.
- **What a relay sees of BeeKEM** (`threat_model.md` A1 and T8): the CGKA group's shape and public keys, operation hashes, exact CGKA operation sizes, padded content sizes, and timing. It does not see path secrets: a relay is excluded from the CGKA group, and the operations it carries encrypt their secrets to the group's members.
- **Membership timing:** a relay learns who joined or left a document, and when, from the Keyline certificates it must evaluate to authorize peers (T8: "Relays must see membership to evaluate capabilities"). Hiding this is a later layer (ADR 067 §5).
- **A relay can evict members from the CGKA group** (G3, P3). Denial of service only.

## Gaps with no design yet

### P11. Deletes

big_hive has no story for deleting a document or retiring a tree. big_repo had none either, as far as the operator recalls. It needs a design: what a delete means for Keyline, for the ciphertext relays hold, and for peers that hold the tree.

### P12. Per-tree tallies (deferred)

Relay limits (ADR 005 §5-7) need total bytes and total commits per tree *after fragmentation*. Standalone and deferred. It pairs with garbage collection (P14).

### P13. The covering re-check

A writer's fragment judged non-covering at store time is never re-evaluated after a later grant (ADR 065 review note). Lane 76 is fixing this.

### P14. Garbage collection of unreadable storage

big_hive stores and relays every authorized byte, including trees it can never read and withheld changes whose author never gains Edit. It is a disk cost, not a correctness one. What the collection pass should do, and its timing, are in `docs/scratch/prod-readiness-ledger.md` under "2026-11-28: big_hive storage garbage".

## Directions, not scheduled

These came from the operator on 2026-11-28 as ideas. Nothing here is built or planned.

### Causal-stability stamps

A poll over the Keyline participant set, where every writer asserts its heads *and* the participant set it sees, gives a stable cut. A stable cut enables:

- history and storage garbage collection;
- a sound trigger for leaf-secret deletion (forward secrecy, ADR 067 §4);
- a cut for combining concurrent revocation watermarks (P2);
- global order stamps.

The cost is liveness: one offline writer stalls the poll.

### Compacting automerge documents through the poll

The poll carries a compacted replacement sedimentree: a new tree generation of the same keyhive document. Signers hold it and swap only when all have signed. Writes during the poll go to both documents (re-run the closure on each); a write that reaches only one restarts the poll.

- It fits the `DocNames { tree, keyhive }` separation, the speculative "expunge and replace a whole tree" idea (clearing bad writes, possibly paired with an epoch-based heuristic), and forward secrecy (re-encrypt current state, drop old epochs).
- Costs: raw change ingests cannot be dual-written; a busy document may never finish; the signers need an agreed compaction function.
- Automerge-level compaction goes to upstream. It is not ours to build now.

### Pruning big_automata part-log tombstones: the creator-anchored poll

**Problem.** Removals and revocations stay in the part log as tombstones forever, for the sake of remote peers (`src/big_automata/part_store.rs:1-10`). Only local okv consumers prune (`okv.rs:15-31`: the store drops tombstones at or below the lowest registered consumer cursor). The operator calls this "the algorithm that suffers the most".

**Why the simple version fails.** Pruning at a floor and letting laggers walk the buckets is too simple: a lagger re-spreads the tombstones it still holds.

**The operator's protocol, a creator-anchored star:**

1. The creator signs a cursor C.
2. Each signer syncs the creator's log through C, then signs its own cursor Si.
3. The poll completes when all have synced through C, the creator has replayed every signer through its Si, and the access sets agree.
4. Signers drop tombstones at or below Si. The creator drops only at or below C and keeps its tail.

Every dropped tombstone is then either everywhere (at or below C) or held by the creator, so the network is wiped except the creator's tail. Rotate creators. Put as a message: the creator says "I've seen up to your S, please sign it", and it signs the peer set. This works only on a Keyline-enabled big_sync backend, since the signers and the access set come from Keyline.

**Open:**

- Whether big_hive removals relay as tombstones at all, or are derived locally by each node from keyhive.
- Whether a cursor below a pruned floor can trigger a bucket walk, so that pruning is safe without unanimity. The replay protocol would have to be able to signal that; not verified.

**Consumer: ADR 011** ("Local-First Task Pools over BigSync", Proposed). The operator names the parked distributed task system as the motivating user. Its routers, the star peers that own a pool, are the natural poll creators, and the readers of the pool's metadata document are the peer set. ADR 011 section 11 avoids the need where a domain has durable compact settlement, and retains terminal records or uses an execution deadline where it does not. The operator stated in conversation on 2026-11-28 that completed-task tombstones are what blocked the task-pool work; ADR 011's own text reasons differently (settlement makes a resurrected task inert), so the two are not reconciled.

## Ephemeral presence is absent between a membership change and the next write

A payload on a document's topic is sealed under the key of the document's current epoch, and keyhive can derive that key only after a member has written since the last membership change (the write rotates the group secret). Until then `NodeEphemeral::publish` answers `PublishError::NoKey` and sends nothing, never cleartext. A publish that triggered the one reconciling CGKA update itself was deferred: that update is an operation committed with a transaction, which a key read cannot make. See "Sealing" in `src/big_hive/ephemeral.rs`.

## Founding with a large history is quadratic and holds the exclusive lock throughout

Status: known, not optimised. Found while building founding-with-content (`BigHive::create_doc` with `NewDoc::content`, which is also how an existing Automerge document is imported). I did not get a timing: the 10 000-change measurement I wanted did not get scheduled on a saturated machine, so the quadratic claim below is from reading, not a trial.

**What happens.** The founding's keyhive run (`Hive::run`, under the exclusive lock) encrypts the whole first history as ONE batch (`Hive::prepare`, the code every shared-lock encryption uses), then the founder writes the commits, fragments, tree and frontier into the same transaction. The one-transaction shape is the point (the document either does not exist or has all its content), and it fixes two costs:

1. **The lock is held for the whole encryption.** Nothing can be encrypted for a document that does not exist yet, and the document exists for no one before its transaction commits, so the encryption cannot move out of the run to the shared-lock path. Every other keyhive call of every individual of this hive (writes, decryptions, serves, rounds) waits for the whole encryption, plus the sealing and signing of every commit and fragment. For a large import that is a stall of the whole hive, proportional to the history.
2. **The batch is quadratic in the history, from reading.** `prepare` hands each change the slice of every earlier preparation as `earlier` (`contents.iter().collect()`, built per item, O(n) each), and keyhive looks a change's predecessors up among them. A history of n changes costs O(n) references per change, O(n^2) in total, on top of the linear work. The same code runs for every burst, where n is small; an import is the first caller where n is a whole history. The fragments add a replay of the history (`drafts_of` applies each change to a fresh document and takes each boundary change's fragment from the document as it is after that change), which is linear in changes plus the size of each fragment.

**Why the one-batch chain is still right.** A change's envelope carries its predecessors' keys, and every predecessor of every change of a whole `Automerge` document is an earlier item of the batch, so no key of any earlier document is needed and nothing is looked up in the store. Chunking the batch (several preparations in one run) would cut the `earlier` slices but would then need the earlier chunks applied before the next is prepared (boundary law 10), and the applies are keyhive calls of their own; it is possible inside the exclusive lock, and it is the first thing to try.

**Directions, in order of effort.** Measure first (a 1 000, 4 000 and 10 000 change import, release build, wall against CPU, as the `perf-investigation` skill says). Then chunk the batch within the run. Failing that, found the document empty and import in bounded groups through `ingest`, which gives up the guarantee for a large history and so needs the operator's say. `Genesis::of` (the replay and the fragments) already runs before the lock, on the caller's task, which is the right place for it.
