//! The Document machine: everything the hive does for one document that is open, wanted or
//! behind, as a pure state machine. It replaces the per-document actor of `big_repo`'s runtime
//! (`DocWorkerMsg`: `PutDoc`, `AcquireInterest`, `CommitDelta`, `ApplySyncSession` and so on)
//! and owns the one live [`automerge::Automerge`] of its document.
//!
//! # What it is, and what it is not
//!
//! The machine is sans-IO in the way of `big_automata`'s `PeerSync` and `Outbox`. It has no
//! awaits, no clock reads, no IO, no channels, no locks and no randomness. Every input is a
//! method on [`Document`]; everything the machine wants done leaves as a [`Command`] from the
//! next [`Document::flush`], which is also the only place the clock is read. A driver owns the
//! machine, executes the commands (storage, the Keyhive boundary, the change listeners), and
//! reports each outcome back through the input that names it. The driver, the Keyhive boundary,
//! the Write coordinator and the Hub are separate pieces that this machine only talks to through
//! commands and inputs, so none of them is needed to test it.
//!
//! One machine exists per document that has a handle, an interest or catch-up work. Which
//! documents have a machine is the Hub's business; so is the idle deadline's consequence: the
//! machine only *reports* that it may be evicted ([`Command::Evictable`]), and the Hub stops it.
//!
//! # The one idea: nothing is visible before it is committed
//!
//! Memory only ever holds committed state *as far as any reader can tell*. A write runs the
//! caller's closure in a transaction on the live document, commits that transaction and takes
//! the bytes of the change it made. From then until the write ends, the live document holds a
//! change that is not yet committed to SQLite, so the machine lets nobody look: reads wait,
//! remote content is not applied, the frontier is not published and the change feed is not
//! notified. The change is encrypted by the Keyhive boundary (which does not change memory),
//! committed to SQLite together with its other rows, and only when the commit reports success
//! does the write end: the document is released, held reads are served and the caller is
//! answered. If the write fails or is aborted instead, the machine throws the live document
//! away and hydrates a new one from committed state, then serves the held reads and later
//! writes from that. A reader therefore never observes a change before `committed`, a failed
//! write leaves nothing behind in memory or on disk, and a crash loses nothing that was ever
//! visible. The price of the design is that a failed write costs a hydration; failures are
//! rare, and a write never copies the document.
//!
//! Changes made by somebody else are written the same way. [`Document::ingest`] takes
//! automerge changes that an external author built on a document of their own and sends as
//! bytes. They are applied to the live document, persisted and released exactly like a local
//! write, with no caller closure: the same pipeline, the same exclusions, the same laws. The
//! multi-document shape builds on this. A caller that locks several documents and mutates
//! their live docs does so with a `BigDocHandle`-level lock on its own side; that lock is not
//! in this machine, which sees one write on one document at a time. The back end, which takes
//! `(document, change bytes)` for N documents from local handles or external authors, is a
//! [`Document::prepare`] or [`Document::ingest`] on each document and one commit by the Write
//! coordinator.
//!
//! # Writers
//!
//! A document is written by several individuals of one node, and every write names its writer
//! (`by`): the individual whose actor the change is made under, who encrypts and signs it, and
//! whose standing keyhive judges ([`Command::PrepareEncrypt`] carries it, so a writer without
//! write access is [`Rejected::Denied`] and nobody else is). One live document serves them all.
//! The machine keeps an automerge actor per writer ([`Start::actors`], filled the first time a
//! writer writes) and sets the live document's actor to the writer's before each change it
//! makes, so two writers' changes never share an (actor, sequence number). The rules that keep
//! an actor from repeating a sequence number (Hub law 12) are therefore per writer: after a
//! commit by one writer that failed or was left undecided the machine asks for another actor for
//! that writer alone ([`Command::NewActor`]); and a read that gives the live document a change
//! of a writer's actor that it does not apply (it waits behind a withheld change or a missing
//! key) retires that writer's actor too, before the writer writes again (`retire_actor` and
//! `Live::held_back`). A writer's first write learns this too: its actor is not known before
//! it writes, so the actors of the changes held back are kept with the live document.
//!
//! # The state machines
//!
//! The machine is four small state machines whose transitions are each written in one place.
//! The enums are private; their names are the vocabulary of the laws.
//!
//! **Phase** (`Phase`): whether there is a live document.
//! - `Cold`: no live document. The machine hydrates when somebody wants it: a handle, an
//!   interest, a queued write or read, or a published frontier that is behind the tree.
//! - `Hydrating { call }`: a [`Command::Hydrate`] is out. Its answer is every change of the
//!   document that can be read now. If some content has no key yet, the answer says which
//!   ([`Materialized::blocked`]). One rule serves a hydration and a live read alike: what can be
//!   read is applied and the rest is blocked, so the document is `Live` and `Remote::Blocked`.
//!   Old big_repo kept a partially decrypted document Ready the same way (`blocked_refs`,
//!   `partially_decrypted`). Only a document that has read nothing at all parks, whether the
//!   read was a hydration or a live one (`unservable`): there is nothing to serve, and an empty
//!   live document would let a write fork the history.
//! - `Live`: the document is in memory, with `applied_rev`, the tree revision through which its
//!   content has been applied or found blocked, and the remote materialization state below.
//! - `Parked { missing }`: a read found content with no key and nothing it could read. Nothing
//!   is readable or writable until the keyhive epoch for this document moves ([`Document::epoch_moved`]) or
//!   the tree does ([`Document::tree_changed`]), either of which sends the machine back to
//!   `Cold` to try again. Reads and writes wait while parked.
//!
//!   **Why a tree change wakes it.** Old big_repo re-walked a document that was
//!   `PendingMaterialization` on every session it received (`doc_worker.rs`
//!   `report_sync_outcome`: `walk = pending || ...`), and ran `retry_blocked_refs` on a live one,
//!   because content that arrives can carry the key of what is blocked: a write's envelope lists
//!   the key of each predecessor it names, which keyhive's causal decrypt follows (see the
//!   [driver's](crate::keyhive_driver) "Decryption"), so no epoch moves when such a key
//!   "arrives". big_hive first woke a live blocked document on a tree change but a parked one
//!   only on an epoch move, and a document that parked on content written concurrently with its
//!   grant stayed parked with every keyhive event delivered. The Hub already forwards every feed
//!   row to the machine and re-queues a parked document's catch-up on one
//!   (`Hub::want_catch_up`), so the decision is this machine's: it alone knows what it is
//!   blocked on, and what crosses is the revision. A hydration still in flight when the tree
//!   moves answers `blocked` for a revision older than the one the machine knows: it does not
//!   park on that answer but reads again ([`Document::hydrated`]).
//!
//! **Writes** (`Writes`): the commit pipeline, at most one write at a time, which is what gives
//! per-document order without any further mechanism. Later writes wait in a FIFO queue.
//! - `Idle`.
//! - `Encrypting { call }`: the change is made (it is in the live document, which nobody may
//!   look at) and out for encryption.
//! - `Committing { call }`: the encrypted change, its frontier row and the epoch it was
//!   encrypted under are out as a [`Command::Commit`]. If the commit reports the epoch stale (a
//!   membership change landed since), nothing was written: the machine encrypts the same
//!   change again, which is the only part that depends on the epoch, and commits again, up to
//!   [`Config::max_stale_retries`] times, and then answers [`Rejected::Stale`].
//! - `HeldForPlan { plan }`: the document was prepared for a multi-document plan (see below)
//!   and waits for [`Document::apply`] or [`Document::abort`]. Nothing else is prepared or
//!   committed on the document until then.
//!
//! **A write is a batch of changes, prepared in order and committed once.** A closure makes
//! exactly one automerge change. A burst of an external author's changes
//! ([`Document::ingest`]) is every change of the author for the document, in causal order, and
//! it is one write: all of them are applied to the live document (those the document already
//! holds are skipped), and the batch goes to the Keyhive boundary as ONE
//! [`Command::PrepareEncrypt`], is committed as ONE [`Command::Commit`] (one executor
//! transaction, one revision of the tree, one sedimentree commit per change), and is applied
//! with ONE [`Command::SettleEncrypt`]. The ticket is answered once, after that commit.
//!
//! What makes this possible is how keyhive prepares a change. A change's encryption names the
//! changes it depends on as predecessors and takes each one's content key from the keys keyhive
//! has *stored*, which a preparation that has not been applied is not; and a preparation that
//! rotates the group key makes a second preparation made beside it stale. Keyhive's prepare
//! therefore takes the earlier preparations of the same batch (`earlier`): a predecessor that one
//! of them wrote gets its key from there, and the rotation of an earlier one is accounted for, so
//! the batch applies in order without going stale. The batch is the unit the machine keeps: the
//! invariant is **a change's encryption is prepared only after every in-hive predecessor's key is
//! applied, or is in the same batch, earlier**. Between batches it is the old rule: the machine
//! never has two batches of one document between preparation and apply (the pipeline is
//! `Encrypting`, `Committing`, then the [`Command::SettleEncrypt`] that has keyhive apply the
//! keys, and only then the next batch's [`Command::PrepareEncrypt`]; the Keyhive boundary holds
//! it until that apply has ended: its law 10, which therefore stays as it was, a batch being one
//! preparation to it).
//!
//! A burst is all or nothing. A failure at any step (the encryption, the commit) fails the whole
//! batch: nothing was committed, the live document is thrown away with the changes in it, and
//! the ticket is answered with the failure. A plan carries one batch per document: a second batch
//! of one document in the same plan is not possible, since a plan prepares all its documents
//! before any commits.
//!
//! **Remote materialization** (`Remote`, inside `Live`): content other nodes committed. The
//! Hub reports the newest tree revision it knows ([`Document::tree_changed`]); the machine asks
//! the driver for the changes it lacks.
//! - `UpToDate`: `applied_rev == known_rev`.
//! - `Behind`: the tree is ahead of what has been applied.
//! - `Applying { call }`: a [`Command::Decrypt`] is out.
//! - `Blocked { refs }`: the last attempt found content with no key. The document stays live and
//!   usable; it tries again on the next epoch move or tree change.
//!
//! **Frontier publication** (`Frontier`): the published `(heads, rev, epoch)` of the document is a
//! row downstream consumers follow. It is `Current` when it reflects the live heads at
//! `applied_rev` and the key epoch the machine knows, `Stale` when it does not, and
//! `Publishing { call, rev, epoch, heads }` while a
//! [`Command::PublishFrontier`] is out. A local write publishes its frontier in its own commit
//! rather than in a second transaction. A document that is blocked is never published: a frontier
//! for half a document would stop the Hub from finding it stale once the keys arrive.
//!
//! These four are not fully independent. While a write is anywhere in the pipeline the live
//! document holds a change that is not committed, so three things wait for it: reads, the
//! publication of the frontier (its heads would include the change) and the notification of
//! listeners (likewise). Remote materialization does not wait. automerge is a CRDT: remote
//! changes may be applied to the live document while a local write is in flight, in either
//! order, with the same result. If the write then fails, the machine hydrates again from
//! committed state, which keeps every durable remote change and drops the local one. A write
//! The frontier's rows are written one at a time: a write does not start while a publication
//! is out, and the frontier is not published while a write is in flight. That ordering is the
//! machine's own. It cannot be left to the document's driver, because the commit of a
//! multi-document plan is run by the Write coordinator, outside it: a publication still in
//! flight could land after the plan's row and take the frontier back (the simulation shows this,
//! `planted_write_while_publishing_is_caught`).
//!
//! **The frontier's epoch (GAP6).** Old big_repo's frontier event carried a `causal_epoch` beside the
//! heads, and big_cabinet's datum-set index re-indexed when either changed, because content that
//! was blocked may decrypt after an access change with the heads untouched. The row here carries
//! `epoch` for the same reason, and an epoch move with the heads unchanged therefore owes a new
//! row (a payload that differs, so the part store gives it a new revision and a walker following
//! the frontier sees it).
//!
//! *What the epoch is.* The document's key epoch ([`Epoch`]): keyhive's per-document counter
//! (`kh_doc_epoch`), which every CGKA operation on the document bumps, so a membership change
//! moves it and nothing else does. old big_repo's `causal_epoch` was a hash of the document's
//! causal-epoch set read from keyhive; this counter is the same fact in the form the executor
//! already validates commits against ([`Plan::if_epoch`]), it totally orders a document's moves
//! (a consumer can tell "later" from "different"), and it costs one point read where the hash
//! cost a walk. The intended difference: it also moves on a CGKA update that opens nothing new,
//! so a consumer may re-read once for no change in what decrypts, never miss one.
//!
//! *What the row's epoch means.* The newest epoch the Hub had told the machine
//! ([`Document::epoch_moved`], and [`Start::epoch`]) when the row was built, with the heads
//! materialized after every read that move began (a read in flight at a move is cancelled and
//! asked again, so no row claims an epoch its content was not read under or after). It can trail
//! the keyhive's own epoch by a move the Hub has not delivered yet, never run ahead of it, and
//! the delivery of that move is what publishes again. It never goes back
//! ([`Start::frontier_epoch`] is at most [`Start::epoch`]).
//!
//! *What owes a row.* `Frontier::Current` also means `frontier_epoch >= epoch` for a document whose
//! tree was ever written (one that has no tree has no heads, and the epoch moves of its founding
//! and of grants made before its first write owe it nothing): a move marks a current frontier
//! stale, a stale one is published once the document is up to date, and a move
//! that lands while a row is out leaves the settled row stale for the newer epoch. An evicted
//! document whose frontier trails is hydrated for it ([`Document::frontier_behind`]), and the Hub
//! starts a machine for a move whose epoch is past the row's ([`crate::hub::EpochMove`]) and, at
//! startup, for a row the feed finds behind ([`crate::hub::FeedRow::epoch_behind`]: a move a
//! previous run never published). The Quint model has no epoch value (its `epoch_moved` is a
//! readability and a wake), so the conformance rig always runs at epoch 0 and this part is held
//! by the laws and the simulation instead (law 5, and the final check that a readable document's
//! frontier epoch is the world's).
//!
//! The frontier row of a local write is the one place a compare-and-set stays. The row
//! carries `if_prior_rev`, the revision the tree was at when the change was made, and the store
//! writes the row only if the tree is still there. Ordering alone would keep the rows in order,
//! but not truthful: remote content that landed in the tree and has not been applied here is
//! missing from the row's heads, yet the row would claim a revision that contains it. The
//! simulation shows this (`without_the_compare_and_set_a_frontier_row_claims_unapplied_content`).
//!
//! # Fragments: a boundary change is committed with its fragment
//!
//! A tree whose documents are only ever loose commits costs one blob per change, in storage and
//! in every sync. Sedimentree stays logarithmic because a commit whose id has a boundary depth
//! under the store's metric heads a *fragment*: one blob that covers everything back to the
//! previous boundary, after which the loose commits it covers are minimized away. Sedimentree
//! cannot read the content to build a fragment (it is ciphertext), so the writer must, and the
//! writer is this machine: it alone holds the live document that the fragment is a bundle of.
//!
//! **Who detects.** [`Config::depth`], the store's metric applied to the new change's hash, is
//! the same test `store_commit` applies to say a commit is on a fragment boundary. A change that
//! passes is a boundary change, and [`Document::flush`] builds its fragment in the same step that
//! makes the change: `get_fragment` for the shape (boundary and checkpoints) and `bundle` over the
//! fragment's members for the bytes, both from the live document, which already holds the change.
//! `big_repo` did this later and elsewhere (a worker serviced the store's `FragmentRequested` out
//! of band, after the commit's notification and outside its transaction); doing it here, before
//! the commit, is what makes the fragment durable exactly when its head is.
//!
//! **What travels.** The change and its bundle are one [`Draft`]. They are encrypted by one call
//! to the Keyhive boundary (the bundle under the change's own content key, so no second
//! preparation, no second key and no second epoch) and commit as one [`Plan`]: the change's
//! commit, its fragment, the frontier row and the keyhive rows in one transaction, and the tree's
//! minimization sees both together, so the head's loose commit is covered at once and the
//! frontier never names a commit that was stored loose and covered later. Because the draft
//! stays in the machine until the commit lands, a stale epoch re-encrypts the change and its
//! fragment together.
//!
//! **Whose.** Every change this machine commits is this node's own write, whether made by a
//! caller's closure or [ingested](Document::ingest) from an external author, so each is fragmented
//! here. A change that *arrives* (remote content applied to the live document) is not: the peer
//! that committed it fragments it, and the fragment arrives with the sync. (`big_repo` likewise
//! answered only the fragment requests of the commits it stored itself.)
//!
//! **Cost and placement.** A bundle is as large as the fragment: one change in about 256 pays
//! for a fragment of about 256 changes, one in 65536 for one of that many. The machine builds it
//! inline in the step that makes the change; the alternative (a clone of the document handed to a
//! worker) costs more than the bundle on every write, and the bundle is wanted before the commit,
//! not after, so inline is the placement.
//!
//! # Checkpoints (GAP4): the machine decides when, the driver executes
//!
//! **What old big_repo did.** A worker wrote a *causal checkpoint* for every writable document on
//! every epoch (`causal_checkpoint_worker.rs`, `reconcile_causal_coverage`, and
//! `ensure_frontier_checkpointed` before a write): a commit under the current epoch whose parents
//! were the materialized heads, so its envelope carried their keys, with an id deterministic in
//! (epoch, covered heads) so concurrent writers wrote the same commit and a rewrite was a no-op, and
//! a plaintext Automerge never saw. Its scope was its own knob (`causal_checkpoint_group_scope`);
//! here the checkpoint rides the heads scope (below).
//!
//! **When one is needed here.** Keyhive gives a member added after content the secrets of before
//! it joined: the invitation wraps what its adder could derive, and every update wraps the earlier
//! secrets its author could derive. The one gap is an epoch concurrent with an add: a member whose
//! add and a head's epoch are concurrent, with no update after both by a member who held that
//! epoch's secret, cannot derive the head. The precise rule is
//! [`uncovered_heads`](crate::keyhive_driver) over keyhive's operation graph, and it is the
//! cipher's ([`Cipher::checkpoint`](crate::cipher::Cipher::checkpoint)); the writer is any node
//! with `Edit` that holds the heads, and its write is what closes the gap (its rotation follows
//! both, and its envelope names the heads). A reader or relay cannot write one, so a new reader
//! stays stuck until such a writer comes online, as in old big_repo. The same rule covers the
//! symmetric case, a member added on a head's branch who cannot derive the current epoch, because
//! it runs over every head of the tree.
//!
//! **Who owns what.** The machine owns *when the question is asked*; the cipher owns the rule that
//! answers it; the driver executes. The machine emits [`Command::Cover`] when the document is live,
//! readable and in the heads scope ([`Document::heads_moved`]: a node asks only for the documents
//! it materializes heads for, so a relay that narrowed its scope writes no checkpoint for the rest),
//! has applied everything the tree holds that it could read (a blocked read waits on keys, which a
//! checkpoint cannot supply), holds no write (the tree is about to change under it), and has not
//! asked about the revision it applied under the current keys. It remembers the revision it last
//! asked at (`covered`), so a question is asked once per applied revision, and forgets it on
//! [`Document::epoch_moved`]: a membership change alters the rule's answer with no commit to show
//! for it, and old big_repo wrote its checkpoints on every epoch for the same reason. The driver
//! reads the tree's heads and the epoch each was made under, asks the cipher, and if one is due
//! commits it as a write of its own (`translate::checkpoint`: no machine, no plan, no frontier row),
//! then answers [`Document::covered`]. A checkpoint is no change of the document: it adds nothing
//! to the live document, moves neither the heads nor the frontier, and answers nobody, so the
//! machine's only state for it is `covered` and the call in flight. What the machine gets from a
//! checkpoint that was written is the same as from any other commit: the feed row of the tree, a
//! read that finds it (which `translate::materialize` counts as delivered and never hands to
//! Automerge), and then, being a new revision, one more question, which the cipher answers "none"
//! because the checkpoint covers the heads. A question in flight keeps the machine from being
//! evictable (law 15). The outcome is ignored beyond ending the call: a reader that cannot write
//! the checkpoint is asked once per revision, not retried; a failed question waits for the tree or
//! the epoch to move. The Keyhive boundary is unchanged: the question rides the opaque payload of
//! its `Decrypt` slot, a read of a loaded document.
//!
//! # Inputs
//!
//! From handles: [`Document::opened`], [`Document::handle_dropped`],
//! [`Document::interest_acquired`], [`Document::interest_released`], [`Document::write`] (the
//! closure builds a change against a transaction, as synchronous CPU work inside the step) and
//! [`Document::read`] (a closure over the live document, which only ever holds committed
//! state). A [`Handle`] carries the machine's generation, so a handle of an earlier machine is
//! recognised and refused.
//!
//! From the Hub: [`Document::tree_changed`] (the change feed) and [`Document::epoch_moved`]
//! (the keyhive epoch for this document moved, with whether the document is readable now).
//!
//! From the Write coordinator: [`Document::prepare`], [`Document::apply`] and
//! [`Document::abort`].
//!
//! Outcomes: [`Document::hydrated`], [`Document::decrypted`], [`Document::encrypted`],
//! [`Document::committed`], [`Document::published`] and [`Document::covered`]. Each names the [`CallId`] of its
//! command, and an outcome for a call that is not in flight changes nothing. A call ends as
//! [`Outcome::Done`], [`Outcome::Failed`] or [`Outcome::Cancelled`].
//!
//! # Commands
//!
//! [`Command::Hydrate`] and [`Command::Decrypt`] go to the driver, which reads the committed
//! content and keys, decrypts it through the Keyhive boundary and answers with automerge
//! changes. [`Command::PrepareEncrypt`] goes to the Keyhive boundary. [`Command::Commit`]
//! carries a [`Plan`]: a plain value naming the rows by kind, never SQL. [`Command::SettleEncrypt`]
//! tells the Keyhive boundary whether a prepared encryption was applied or dropped.
//! [`Command::Prepared`] answers the Write coordinator. [`Command::Reply`] answers a handle.
//! [`Command::Notify`] tells change listeners that heads moved. [`Command::PublishFrontier`]
//! writes the frontier row. [`Command::Cover`] asks the driver whether the tree is due a causal
//! checkpoint and to write it if so. [`Command::Cancel`] asks the driver to abort a call, which still
//! reports. [`Command::Evictable`] reports an idle machine to the Hub.
//!
//! # Multi-document plans
//!
//! The Write coordinator sends [`Document::prepare`] to each document of a plan. The machine
//! makes the change on the live document, as for a write, and answers
//! [`Command::Prepared`] with the change bytes and the frontier row the plan must carry. It
//! then holds the document until [`Document::apply`] (the plan committed: apply the change)
//! or [`Document::abort`] (it did not). A single-document write is the same protocol run by
//! the machine itself.
//!
//! A plan holds every document it has prepared until all of them are, so it must not wait for
//! something that may never come. A parked document therefore refuses to prepare, whether the
//! plan reached it before or after it parked, and the coordinator aborts the plan. An unreadable
//! document refuses too ([`Rejected::Unreadable`]). A document that is merely hydrating or
//! busy answers when it can: that wait ends.
//!
//! # Laws
//!
//! 1. **Readers see only committed state.** No read is served, and no notification is sent,
//!    while the live document holds a change that is not committed. A failed or aborted write
//!    leaves nothing: the live document is rebuilt from committed state before anybody looks
//!    again. (A reader could otherwise see state a crash erases.)
//! 2. **Per-document order.** Writes apply in submission order, and each is built on a state
//!    that includes every earlier write. (One in flight at a time, FIFO.)
//! 3. **Read your writes.** A handle whose write returned sees that write: the reply is sent
//!    once the change is committed, and reads wait for the write that is in flight.
//! 4. **Plans hold the document.** While prepared for a plan, no other write is prepared or
//!    committed on the document; on `apply` or `abort` the held writes resume in order.
//!    (Otherwise a plan's commit could be built on a state the plan's other documents never
//!    saw.)
//! 5. **Frontier.** `frontier_rev <= applied_rev <= known_rev`. A local write publishes its
//!    frontier in its own commit; remote content publishes once applied. A readable document is
//!    never left with `frontier_rev < known_rev` and nothing in flight, parked or blocked.
//!    A frontier is never ahead of what was applied, and a frontier's epoch is never ahead of the
//!    key epoch nor left behind it once the document is up to date (the frontier's epoch above).
//!    Hydration also checks the published heads: author filtering can change the visible
//!    document without moving the tree revision or the key epoch.
//! 6. **Parked means blocked.** A document that could read none of its content lacks keys for it
//!    (one that read some is `Live` and blocked, whether it hydrated or was read live), and leaves
//!    `Parked` on `epoch_moved` or `tree_changed` by trying again (a hydration that answers
//!    `blocked` for a revision older than the tree it has since been told of does not park, it
//!    tries again). No
//!    key arrival is lost: an `epoch_moved` that finds a read in flight (a hydration or a
//!    decryption, which began under the old keys and may answer `blocked` for what the move
//!    unlocked) cancels it and asks again, so a document is never left parked or blocked with all
//!    its keys present and nothing to wake it.
//! 7. **Eviction.** [`Document::evictable`] holds only with no handles, no interest, nothing in
//!    flight and nothing held, and no catch-up work left. Evicting loses nothing, because
//!    everything live is committed (no write is in flight to leave an uncommitted change). A
//!    read that waits belongs to the handle that asked, and dropping the handle refuses it
//!    ([`Rejected::StaleHandle`]): nobody can be waiting for it, and a parked document would
//!    otherwise stay unevictable (so a draining Hub would wait) until keys that may never come.
//! 8. **Unreadable documents are never hydrated.** No `Hydrate` or `Decrypt` is issued while
//!    the machine has been told the document is unreadable.
//! 9. **Subscribers hear every move of the heads.** A holder of a handle is told, by
//!    [`Command::Notify`], every time the document's heads move after it subscribed, whatever
//!    the cause: a local commit ([`Origin::Local`]), remote content applied to the live
//!    document, or a hydration (after a park, a failed write or an eviction) that ends on heads
//!    other than the ones last announced ([`Origin::Remote`]: the content came from the tree).
//!    The machine keeps the heads it last announced for this. It does not announce while a write
//!    is in flight (law 1; the write's end or the hydration after its failure tells), a
//!    hydration with no handle open (nobody to tell), or a hydration that changed nothing.
//! 10. **A write at heads is built on those heads, or refused.** A write that names heads
//!     ([`Edit::at`]) is made in a transaction that reads the document as of them, and its change
//!     depends on them. If the live document does not hold every one of them the write is
//!     refused with [`Rejected::UnknownHeads`] and changes nothing; it is never made at the
//!     current heads instead. The caller verified or computed what it writes against those heads,
//!     so a silent fallback would commit a change on state it never saw. The machine does not
//!     wait for the heads either: whether they will arrive is the caller's to judge, and waiting
//!     would hold the pipeline for content that may never come.
//!     A write may also expect the live heads ([`Edit::if_heads`]): they are compared with the
//!     live document's when the write is applied, on this machine's own serialization of writes
//!     with remote content, and a mismatch is [`Rejected::HeadsMoved`] with nothing changed.
//!     The caller's closure cannot do this: it sees only its own transaction's heads.
//! 11. **A write is committed with the options it carries.** The message and time of an
//!     [`Edit`]'s commit options are the change's own, so they are in its hash and in what is
//!     stored. (A caller that must recognise its change after a crash, when it does not know
//!     whether the commit landed, looks for the message it gave.)
//! 12. **A write that fails leaves nothing, and says why.** A closure that fails (an automerge
//!     error, or a failure of the caller's own type, [`OpError::Typed`]) has its transaction
//!     rolled back and the write is answered with the failure itself: [`Rejected::Op`] for
//!     automerge's, [`Rejected::Aborted`] with the caller's value intact. A keyhive refusal to
//!     encrypt the change ([`Outcome::Denied`]) is [`Rejected::Denied`], not a failure to retry.
//! 13. **A boundary change is committed with its fragment.** Every change this machine commits
//!     whose hash has a boundary depth under [`Config::depth`] is encrypted with its fragment's
//!     bundle ([`Draft::fragment`]) and committed in the same [`Plan`], exactly once (a
//!     re-encryption after a stale epoch repeats the same bundle, never a second one), and a
//!     change that is not a boundary carries none. In a burst every change is tested alike: the
//!     fragment of a later change is built from the document after that change, in order, so it
//!     may cover earlier changes of the same burst. A commit that landed therefore leaves the
//!     tree equal to the minimized sedimentree of the document's changes with their fragments,
//!     and a reader that hydrates from the tree gets the same document. The bundle is verified
//!     when it is built (decoded, it holds exactly the fragment's members) and a mismatch
//!     panics: a fragment covering the wrong set would let minimization delete history.
//! 14. **A burst is all or nothing.** The changes of one [`Document::ingest`] are committed by one
//!     commit (every change's commit and fragment in one transaction), so after any failure,
//!     cancellation or crash the store holds all of them or none. (A burst of one commit per
//!     change would leave a prefix.) The machine, for its part, never answers a burst before
//!     that one commit has landed.
//! 15. **A checkpoint is asked about once per applied revision and epoch, and only when it can
//!     help.** [`Command::Cover`] is issued only for a live, readable document in the heads scope
//!     that is up to date (not behind, not blocked on keys) with no write in flight, at most once
//!     per applied tree revision and per [`Document::epoch_moved`], and never while one is already
//!     out. A document out of the heads scope is never asked about, so never checkpointed. A
//!     document with a question out or one due is not evictable. (Whether a checkpoint is *due* is
//!     the cipher's, over keyhive's operation graph; the machine's law is only when to ask.)
//! 16. **A keyhive move is audited once, and only a live document is rebuilt.** A revocation can
//!     rule out a change the live document already applied (the Keyline's `retain` watermark: see
//!     the backend's module docs), and nothing in the tree says so. [`Document::epoch_moved`] of a
//!     readable document therefore makes the machine owe an audit, issued as [`Command::Audit`]
//!     once the document is live (a cold or hydrating one applied nothing: what it hydrates is judged
//!     afresh) and never while one is out. The driver answers [`Document::audited`] with whether the
//!     backend found an applied change that no longer stands; `true` makes the machine hydrate again
//!     from storage, which leaves the change out, once no write holds the live document. The
//!     rebuild waits for any publication to settle so the snapshot sees its row. In heads scope
//!     a retraction still owes this check after the last handle or interest goes away. A document
//!     with an audit out or due is not evictable. (Whether a change stands is the backend's; the
//!     machine's law is only when to ask and what to do with the answer. Old `big_repo` never
//!     re-judged applied content, so it had no counterpart.)
//!
//! # How a local commit and remote content meet
//!
//! Tree revisions come from one sequence for the hive, and the feed reports a tree only at its
//! latest revision, so a local commit at revision `R` may have replaced the feed row of a remote
//! commit that landed just before it. The machine therefore advances `applied_rev` to `R` only
//! when [`Landed::prior_rev`], the revision the tree had inside the commit's transaction, equals
//! the `applied_rev` it had; otherwise it stays behind and fetches. The frontier row of a plan
//! carries `if_prior_rev` for the same reason: the store writes it only if the tree is still at
//! that revision, so it can never claim content the machine has not applied.
//!
//! # Failures
//!
//! A write that fails (encryption or commit) is answered to its caller with
//! [`Rejected::Failed`] and never retried here: nothing was applied, and the caller knows what
//! to do. A hydration, decryption or publication that fails is retried on a backoff ladder
//! ([`Config`]); the clock is read in `flush`, so a failure only marks the machine and the next
//! flush fixes the deadline. A cancelled call frees its slot and costs no backoff. A caller's
//! closure that fails is a refusal ([`Rejected::Op`]), not a crash: it is the caller's input.
//! A broken invariant (a plan applied that holds nothing, a read that goes back in time) panics.
//!
//! # Where the machine's neighbours come in
//!
//! The Hub starts and stops machines, forwards the feed and epoch moves, and owns the catch-up
//! scheduler that wakes documents whose frontier is stale. The Write coordinator drives plans.
//! The Keyhive boundary does hydration decryption and encryption, and the driver runs the SQL.
//! None of them is in this module. Their interfaces here are the commands and inputs above,
//! kept abstract so each lane can change its side without touching the machine's logic.
//!
//! # Open questions and hooks
//!
//! - Author filtering at read time (automerge 0.12's author APIs): the hook is the answer to
//!   `Hydrate` and `Decrypt`, which are changes the driver has already filtered.
//! - Write pipelining: one commit in flight per document. The `Writes` enum is where
//!   pipelining would change.
//! - A bound on the held-write queue (refuse writes when it is full): not built.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::time::Duration;

use automerge::ActorId;
use automerge::Automerge;
use automerge::Change;
use automerge::ChangeHash;
use automerge::PatchLog;
use big_automata_rpc_core::Rev;
use keyhive_core::principal::individual::id::IndividualId;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::depth::Depth;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::loose_commit::id::CommitId;
pub use web_time::Instant;

mod draft;
pub use draft::Bundle;
pub use draft::Draft;

pub mod driver;

mod edit;
pub use edit::Edit;
pub use edit::OpError;
pub use edit::Written;

mod inputs;

mod pump;
pub(crate) use pump::drafts_of;

mod read;
use read::Asked;
pub use read::NotYet;
pub use read::Read;
pub use read::ReadAtOp;
pub use read::ReadOp;

#[cfg(test)]
mod sim;

mod start;
pub use start::ActorOf;
pub use start::Start;

#[cfg(test)]
pub(crate) mod tests;

/// The id of a command that expects an answer, fresh per command, never reused.
pub type CallId = u64;

/// The caller's name for a read or a write, echoed in its [`Command::Reply`]. Unrelated to
/// [`CallId`]: the machine never interprets it.
pub type Ticket = u64;

/// A multi-document plan, named by the Write coordinator.
pub type PlanId = u64;

#[derive(Debug, Clone)]
pub struct Config {
    /// How long an evictable machine waits before it reports [`Command::Evictable`].
    pub idle_ttl: Duration,
    /// The backoff ladder of calls that failed: hydrating, decrypting and publishing. A failed
    /// write is answered to its caller and never retried here.
    pub min_backoff: Duration,
    pub max_backoff: Duration,
    /// How many times a write whose commit found its epoch stale encrypts again before it is
    /// answered with [`Rejected::Stale`].
    pub max_stale_retries: u32,
    /// The store's depth metric, applied to a change's hash: a change of a boundary depth (above
    /// zero) heads a fragment, which the machine builds along with the change ([`Draft`]).
    ///
    /// **In production this is `CountLeadingZeroBytes` and nothing else.** The fragment is
    /// automerge's (`get_fragment`), which runs between hashes with a leading zero byte, so a
    /// metric that calls other hashes boundaries yields a fragment whose boundary is not deeper than
    /// its head, and a tree minimal under that metric deletes history the bundle does not hold
    /// (the restart of such a hive read an empty document). The field exists so the machine's
    /// simulation, which has no store, can make boundaries common. It is the value the hive
    /// hands its sedimentree store too, so the two cannot differ.
    pub depth: fn(CommitId) -> Depth,
    /// A bug planted on purpose in the machines this config starts, for the suites that run the
    /// real drivers (the simulations set the machine's own field).
    #[cfg(test)]
    pub(crate) plant: Option<Plant>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            idle_ttl: Duration::from_secs(30),
            min_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            max_stale_retries: 3,
            depth: |id| CountLeadingZeroBytes.to_depth(id),
            #[cfg(test)]
            plant: None,
        }
    }
}

/// A handle to the machine that issued it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Handle {
    pub generation: u64,
    pub id: u64,
}

/// A call's terminal event. Every call reports exactly once; a cancelled call may report its
/// real result if it raced the cancel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome<T> {
    Done(T),
    Failed,
    /// An encryption only: keyhive refused it, because the writer may not write the document
    /// (see [`Rejected::Denied`]).
    Denied,
    Cancelled,
    /// A commit only: the transaction found that the epoch of document `doc` is not the one the
    /// plan was encrypted under, and wrote nothing.
    Stale {
        doc: u64,
    },
}

/// A document's key epoch: the version of its CGKA state that content is encrypted under. A
/// membership change moves it.
pub type Epoch = u64;

/// Content that has no key yet, named by what the driver knows it by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ContentRef(pub [u8; 32]);

/// What reading the document's content found: the automerge changes and bundles it could
/// decrypt, the tree revision it read them at, and the content it could not.
#[derive(Debug, Clone)]
pub struct Materialized {
    pub changes: Vec<Change>,
    /// The plaintext of fragments: automerge bundles, loaded with `load_incremental` (a bundle
    /// names changes outside itself, which an empty or live document queues until they arrive).
    /// Applied before `changes`, which may depend on them.
    pub bundles: Vec<Vec<u8>>,
    pub rev: Rev,
    /// The published row read before the tree. Its revision and epoch can match even
    /// when an author audit has since changed which heads may be shown.
    pub frontier: crate::executor::Frontier,
    pub blocked: Vec<ContentRef>,
    /// Whether the read left out stored items because their author has never held `Edit` over the
    /// document. The machine does not park or block on them (the document is complete as far as
    /// its writers go); it only reads again when the keyhive epoch moves, which is what the
    /// local Keyline's new grants report, since a grant may have made an author an editor.
    pub withheld: bool,
}

/// The changes of one write after the Keyhive boundary encrypted them, not yet applied there: one
/// ciphertext (and its fragment's, where it heads one) per change, in the order the changes were handed over. The machine does not look
/// inside; `token` names the one preparation of the whole batch for [`Command::SettleEncrypt`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptedBatch {
    pub token: u64,
    pub ciphertexts: Vec<Vec<u8>>,
    /// The document's key epoch the content was encrypted under.
    pub epoch: Epoch,
    /// The ciphertext of each change's [`Draft::fragment`] bundle, in order: `Some` exactly where
    /// the request carried one. Each commits with its change.
    pub fragments: Vec<Option<Vec<u8>>>,
}

/// What a commit's transaction reports for this document's tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Landed {
    /// The revision the commit's batch drew.
    pub rev: Rev,
    /// The revision the tree had inside the same transaction, before the batch.
    pub prior_rev: Rev,
}

/// The frontier row that goes with a change: the heads after it, written only if the tree's
/// revision before the batch is `if_prior_rev`, and the key epoch the document was materialized
/// at (the module docs' "The frontier's epoch").
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontierRow {
    pub heads: Vec<ChangeHash>,
    pub if_prior_rev: Rev,
    pub epoch: Epoch,
}

/// The rows of one document's write, by kind. The driver turns them into the stores' rows (the
/// commit, the tree revision bump and pruning, the content key, any CGKA rows, the part store
/// and outbox rows) in one transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub batch: EncryptedBatch,
    pub frontier: Option<FrontierRow>,
    /// The commit is refused ([`Outcome::Stale`]) if the document's epoch is no longer this.
    /// Only the plan's own documents are checked.
    pub if_epoch: Option<Epoch>,
    /// The live document's heads with the plan's changes in them. The executor records them as
    /// the document's content heads (keyhive's revocation watermark), whether or not the plan
    /// publishes a frontier.
    pub heads: Vec<ChangeHash>,
}

/// What the Write coordinator gets back from [`Document::prepare`].
#[derive(Debug, Clone, PartialEq)]
pub struct PlanPrepared<O> {
    /// The changes the work made, in the order they were made, each with the fragment it heads
    /// if its hash is a boundary; empty if nothing changed.
    pub changes: Vec<Draft>,
    pub frontier: Option<FrontierRow>,
    /// The closure's output; `None` for an ingest.
    pub out: Option<O>,
    /// The live document's heads once this work is applied to it: with the change in them if
    /// one was made, the heads it already had if not. No remote content moves them while the
    /// plan holds the document (law 1).
    pub heads: Vec<ChangeHash>,
}

/// Why a request was refused. Nothing was changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejected<O> {
    /// The handle is not open on this machine (it was dropped, or it is from an earlier one).
    StaleHandle,
    Unreadable,
    /// The document is parked on keys that have not arrived, which a plan cannot wait for while
    /// it holds other documents.
    Parked,
    /// The caller's closure failed with an automerge error (the message of it).
    Op(String),
    /// The caller's closure refused with a failure of its own ([`OpError::Typed`]), given back
    /// as it was.
    Aborted(O),
    /// A write at heads ([`Edit::at`]) named heads the live document does not hold. Nothing was
    /// changed. They may arrive later (remote content not yet applied), which is the caller's to
    /// retry on.
    UnknownHeads(Vec<ChangeHash>),
    /// A write that expects the live heads ([`Edit::if_heads`]) found others: the document moved
    /// since the caller read it. Nothing was changed; `live` are the heads it found, for the
    /// caller to read the document again and decide.
    HeadsMoved {
        live: Vec<ChangeHash>,
    },
    /// An ingested change depends on changes that neither the live document nor the burst before
    /// it holds (they may be unmaterialized here, or not have arrived). Nothing was changed. The
    /// change cannot be encrypted, since keyhive names its predecessors and holds no key for
    /// them, which is not a refusal of the writer ([`Rejected::Denied`]): the document is not ready
    /// for this burst, and the caller may send it again once the dependencies are here.
    MissingDependencies(Vec<ChangeHash>),
    /// Keyhive refused to encrypt the change: the writer may not write this document. Not a
    /// failure of the hive, and retrying does not help until membership changes.
    Denied,
    /// A read that does not wait found the document not readable yet ([`Document::try_read`]).
    NotYet(NotYet),
    /// Encrypting or committing failed.
    Failed,
    /// The document's key epoch kept moving between encryption and commit, past the retry limit.
    Stale,
}

impl<O> Rejected<O> {
    /// The same refusal with the caller's own failure ([`Rejected::Aborted`]) turned into
    /// another type. Every other variant carries no output.
    pub fn map_aborted<P>(self, convert: impl FnOnce(O) -> P) -> Rejected<P> {
        match self {
            Rejected::StaleHandle => Rejected::StaleHandle,
            Rejected::Unreadable => Rejected::Unreadable,
            Rejected::Parked => Rejected::Parked,
            Rejected::Op(message) => Rejected::Op(message),
            Rejected::Aborted(output) => Rejected::Aborted(convert(output)),
            Rejected::UnknownHeads(heads) => Rejected::UnknownHeads(heads),
            Rejected::HeadsMoved { live } => Rejected::HeadsMoved { live },
            Rejected::MissingDependencies(deps) => Rejected::MissingDependencies(deps),
            Rejected::Denied => Rejected::Denied,
            Rejected::NotYet(why) => Rejected::NotYet(why),
            Rejected::Failed => Rejected::Failed,
            Rejected::Stale => Rejected::Stale,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Local,
    Remote,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Command<O> {
    /// Read every change of the document that can be read now.
    Hydrate {
        call: CallId,
    },
    /// Read the changes the document lacks, given its `heads`, at a tree revision of at least
    /// `rev`. The heads may name the change of a write in flight, which is not committed: the
    /// driver answers with what it can prove the document lacks.
    Decrypt {
        call: CallId,
        heads: Vec<ChangeHash>,
        rev: Rev,
    },
    /// Encrypt the changes of one write as one preparation, in order: each is prepared with the
    /// earlier ones as its predecessors' keys, so a change may name another of the batch.
    PrepareEncrypt {
        call: CallId,
        /// The individual that wrote the changes: the cipher encrypts and judges them as it.
        by: IndividualId,
        changes: Vec<Draft>,
    },
    Commit {
        call: CallId,
        plan: Plan,
    },
    /// The preparation `token` was committed (`applied`) or will not be (dropped).
    SettleEncrypt {
        token: u64,
        applied: bool,
    },
    Prepared {
        plan: PlanId,
        result: Result<PlanPrepared<O>, Rejected<O>>,
    },
    Reply {
        ticket: Ticket,
        result: Result<O, Rejected<O>>,
    },
    /// The answer to [`Document::write`]: the closure's output and the heads the commit left, or
    /// why nothing was committed.
    Wrote {
        ticket: Ticket,
        result: Result<Written<O>, Rejected<O>>,
    },
    /// The answer to [`Document::ingest`]: the changes are committed and applied, with the document's heads then, or were not.
    Ingested {
        ticket: Ticket,
        result: Result<Vec<ChangeHash>, Rejected<O>>,
    },
    /// The live document's heads moved.
    Notify {
        origin: Origin,
        heads: Vec<ChangeHash>,
    },
    PublishFrontier {
        call: CallId,
        heads: Vec<ChangeHash>,
        rev: Rev,
        epoch: Epoch,
    },
    /// Abort a call in flight. Its outcome is still reported.
    Cancel {
        call: CallId,
    },
    /// Ask the Hub for a fresh automerge actor for the writer `by`, answered by
    /// [`Document::actor_assigned`]. The machine asks after a commit by `by` that failed or was
    /// left undecided, and waits for the answer before it hydrates again.
    NewActor {
        call: CallId,
        by: IndividualId,
    },
    /// Ask the cipher whether the tree is due a causal checkpoint (GAP4: see the module docs) and
    /// write it if so; answered by [`Document::covered`]. The machine decided that the question is
    /// worth asking (the document is live, readable, in the heads scope and has applied a tree
    /// revision nobody has asked about under the current keys); the driver only reads the tree's
    /// heads, asks, and writes the commit.
    Cover {
        call: CallId,
    },
    /// Ask the backend whether the Keyline now rules out a change the live document applied (a
    /// revocation arrived whose watermark does not reach it; see the backend's module docs),
    /// answered by [`Document::audited`]. The machine decided that the question is worth asking
    /// (a keyhive move left the document readable, and it is live); the driver only reads.
    Audit {
        call: CallId,
    },
    /// The machine has been idle for the configured time and may be stopped.
    Evictable,
}

/// Content given to an empty document that could not start it yet (see `apply_found`).
#[derive(Default)]
struct Stuck {
    bundles: Vec<Vec<u8>>,
    changes: Vec<Change>,
}

struct Live {
    doc: Automerge,
    /// Retried with every later read's content, until the document has some.
    stuck: Stuck,
    applied_rev: Rev,
    remote: Remote,
    /// The latest read left out items whose author has never held `Edit`
    /// ([`Materialized::withheld`]): a keyhive epoch move reads again.
    withheld: bool,
    /// The Keyline now rules some change this document applied out ([`Document::audited`]): the
    /// live document is thrown away and hydrated again from storage, which leaves it out, as
    /// soon as no write holds the live document.
    rebuild: bool,
    /// The actors of the changes a read gave this document that it does not hold
    /// ([`apply_found`]): a writer under one of them must take another before its first write.
    held_back: BTreeSet<ActorId>,
}

enum Phase {
    Cold,
    Hydrating { call: CallId },
    Live(Box<Live>),
    Parked { missing: Vec<ContentRef> },
}

enum Remote {
    UpToDate,
    Behind,
    Applying { call: CallId },
    Blocked { refs: Vec<ContentRef> },
}

enum Frontier {
    Current,
    Stale,
    Publishing {
        call: CallId,
        rev: Rev,
        epoch: Epoch,
        heads: Vec<ChangeHash>,
    },
}

/// What a write is: a caller's closure, which makes one change, or the changes an external author
/// built (a burst, in causal order), which are made, encrypted and committed together: see the
/// module docs on bursts.
pub enum Work<O> {
    Op(Edit<O>),
    Changes(Vec<Change>),
}

impl<O> std::fmt::Debug for Work<O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Work::Op(_) => write!(f, "Op(..)"),
            Work::Changes(changes) => write!(f, "Changes({})", changes.len()),
        }
    }
}

/// A change made on the live document, waiting for its commit.
struct Built<O> {
    /// The individual that wrote the changes.
    by: IndividualId,
    /// The changes and their fragments, which an encryption that has to be repeated is made from
    /// again.
    drafts: Vec<Draft>,
    /// The frontier row the commit carries, if the document was in a state to publish.
    frontier: Option<FrontierRow>,
    /// The closure's output; `None` for an ingest, which has no closure.
    out: Option<O>,
    /// The live document's heads with the change in them, answered once it is durable.
    heads: Vec<ChangeHash>,
}

/// What a write did to the live document.
struct Drafted<O> {
    /// Each change to commit with its fragment, in order; empty if nothing changed.
    drafts: Vec<Draft>,
    frontier: Option<FrontierRow>,
    out: Option<O>,
    heads: Vec<ChangeHash>,
}

enum Writes<O> {
    Idle,
    Encrypting {
        call: CallId,
        ticket: Ticket,
        built: Built<O>,
        /// Encryptions repeated so far because the commit found its epoch stale.
        attempts: u32,
    },
    Committing {
        call: CallId,
        ticket: Ticket,
        token: u64,
        built: Built<O>,
        attempts: u32,
    },
    /// Prepared for `plan`. The change is already in the live document.
    HeldForPlan {
        plan: PlanId,
        /// The writer of the held work: its actor is the one replaced if the plan is aborted
        /// after its commit was sent.
        by: IndividualId,
        frontier: Option<FrontierRow>,
        /// Whether the work changed anything: a plan that did not has nothing to apply, and
        /// aborting it costs nothing.
        changed: bool,
    },
}

enum Queued<O> {
    Write {
        ticket: Ticket,
        by: IndividualId,
        work: Work<O>,
    },
    Plan {
        plan: PlanId,
        by: IndividualId,
        work: Work<O>,
    },
}

/// The idle deadline: armed while the machine is evictable.
enum IdleClock {
    Busy,
    Counting(Instant),
    Reported,
}

/// The backoff of failed hydrating, decrypting and publishing. A failure only marks `arm`;
/// the next flush reads the clock and fixes the deadline.
#[derive(Default)]
struct Retry {
    failures: u32,
    arm: bool,
    until: Option<Instant>,
}

/// Bugs planted on purpose, to show the simulation catches them (see `tests`).
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Plant {
    /// Reads are served while a write is in flight, and see its uncommitted change (law 1).
    ServeReadsDuringWrite,
    /// The queue is served last in, first out (law 2).
    LifoQueue,
    /// The frontier is published at the newest known revision (law 5).
    FrontierAhead,
    /// A prepared plan does not hold the document (law 4).
    PlanDoesNotHold,
    /// An unreadable document is hydrated (law 8).
    HydrateUnreadable,
    /// A local commit is taken to have applied everything below its revision, without the
    /// check against the revision the tree had before it (laws 1 and 5).
    TrustLandedRev,
    /// A commit found stale is applied as if it had landed (law 7).
    ApplyOnStale,
    /// The frontier is published while a write is in flight, so its heads include a change that
    /// is not committed (law 1).
    PublishDuringWrite,
    /// A remote change applied during a write notifies listeners of heads that include the
    /// write's uncommitted change (law 1).
    NotifyDuringWrite,
    /// The machine keeps its actor after a failed commit, so the next change reuses the failed
    /// one's sequence number (laws 1 and 2).
    ReuseActor,
    /// A commit's frontier row is taken to be written when the tree is at the machine's current
    /// applied revision, not at the revision the row expected: remote content applied during
    /// the write makes the two differ (law 5).
    FrontierByCurrentRev,
    /// A write starts while the frontier is being published, so a plan's commit can land before
    /// the publication and the row goes back (law 5).
    WriteWhilePublishing,
    /// A write at heads the live document does not hold is made at the current heads (law 10).
    WriteAtUnheldHeads,
    /// A write's commit options are dropped: its change has the default message (law 11).
    DropCommitOptions,
    /// A write whose closure failed commits what the closure had made before it failed, and
    /// answers the failure (laws 1 and 12).
    CommitFailedClosure,
    /// A boundary change is committed without its fragment, which is never built afterwards
    /// (law 13).
    DropFragment,
    /// A fragment's bundle is built one member short (law 13).
    ShortFragment,
    /// The store lands only the first change of a burst when the process dies with its commit in
    /// flight, as a commit per change would (law 14). The fault is in the simulation's store, not
    /// the machine: it shows the law's check is live.
    PartialBurstLanding,
}

/// The machine. `O` is what a read or a write closure returns to its caller.
pub struct Document<O> {
    config: Config,
    generation: u64,
    /// Where each writer's actor comes from, and the ones in use: filled from `actor_of` the
    /// first time a writer writes, replaced by the Hub's answer to [`Command::NewActor`].
    actor_of: ActorOf,
    actors: BTreeMap<IndividualId, ActorId>,
    readable: bool,
    /// Whether the document is in the heads scope: out of it the machine hydrates for its
    /// handles and interests only, and publishes no frontier ([`Document::heads_moved`]).
    publishes: bool,
    handles: BTreeSet<u64>,
    next_handle: u64,
    interest: u32,
    idle: IdleClock,
    /// The newest tree revision reported.
    known_rev: Rev,
    /// The revision the published frontier reflects.
    frontier_rev: Rev,
    /// The newest key epoch the Hub reported, and the one the published frontier was
    /// materialized at. A frontier is owed while either trails: the tree's revision or the epoch
    /// ([`Document::frontier_behind`]).
    epoch: Epoch,
    frontier_epoch: Epoch,
    phase: Phase,
    frontier: Frontier,
    writes: Writes<O>,
    queue: VecDeque<Queued<O>>,
    /// Reads waiting for a live document, each with the handle that asked: a dropped handle's
    /// reads are let go with it ([`Document::handle_dropped`]). A read that does not wait is
    /// here only until the flush that asked for it ends, when what is left of it is refused
    /// ([`NotYet`]).
    reads: VecDeque<Asked<O>>,
    next_call: CallId,
    /// Cancelled calls the driver has yet to report; their outcomes change nothing.
    stopping: BTreeSet<CallId>,
    /// Commands decided by an input, ahead of the next flush's.
    pending: Vec<Command<O>>,
    retry: Retry,
    /// A call out for a fresh actor of one writer: nothing is hydrated until it is answered. One
    /// at a time for the whole document, since the wait blocks the hydration, which is
    /// document-wide.
    awaiting_actor: Option<(CallId, IndividualId)>,
    /// The writers whose actor a read gave the live document a change of that it does not hold:
    /// each actor is replaced (law 12) as soon as no write holds the document.
    retire_actor: BTreeSet<IndividualId>,
    /// The checkpoint question in flight ([`Command::Cover`]), and the tree revision the last one
    /// was asked at. `covered` is `None` until the first is asked and after an epoch move (the
    /// rule reads keyhive's operation graph, which a membership change alters without any new
    /// commit), so a question is asked once per applied revision and once per epoch move.
    covering: Option<CallId>,
    covered: Option<Rev>,
    /// A keyhive move ([`Document::epoch_moved`]) left the document readable and nobody has asked
    /// the backend since whether it still stands ([`Command::Audit`]); and the audit in flight.
    audit_due: bool,
    auditing: Option<CallId>,
    /// The heads the last [`Command::Notify`] named: what the handles were last told, empty
    /// before the first. A hydration that ends on other heads notifies (law 9).
    told: Vec<ChangeHash>,
    #[cfg(test)]
    plant: Option<Plant>,
}

impl<O> Document<O> {
    pub fn new(config: Config, start: Start) -> Self {
        assert!(
            start.frontier_rev <= start.known_rev,
            "a frontier cannot be ahead of the tree"
        );
        assert!(
            start.frontier_epoch <= start.epoch,
            "a frontier cannot be ahead of the key epoch"
        );
        #[cfg(test)]
        let plant = config.plant;
        Self {
            config,
            generation: start.generation,
            actor_of: start.actors,
            actors: BTreeMap::new(),
            readable: start.readable,
            publishes: start.heads,
            handles: BTreeSet::new(),
            next_handle: 0,
            interest: 0,
            idle: IdleClock::Busy,
            known_rev: start.known_rev,
            frontier_rev: start.frontier_rev,
            epoch: start.epoch,
            frontier_epoch: start.frontier_epoch,
            phase: Phase::Cold,
            frontier: if start.frontier_rev == start.known_rev
                && (start.known_rev == 0 || start.frontier_epoch == start.epoch)
            {
                Frontier::Current
            } else {
                Frontier::Stale
            },
            writes: Writes::Idle,
            queue: VecDeque::new(),
            reads: VecDeque::new(),
            next_call: 0,
            stopping: BTreeSet::new(),
            pending: Vec::new(),
            retry: Retry::default(),
            awaiting_actor: None,
            retire_actor: BTreeSet::new(),
            covering: None,
            covered: None,
            audit_due: false,
            auditing: None,
            told: Vec::new(),
            #[cfg(test)]
            plant,
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Whether the published frontier trails the key epoch. A document whose tree was never
    /// written has no heads to publish, so a move of its epoch (every founding and grant makes
    /// one) owes it nothing.
    fn epoch_owed(&self) -> bool {
        self.known_rev > 0 && self.epoch > self.frontier_epoch
    }

    /// Whether the published frontier trails what the machine knows: the tree has moved past the
    /// revision it reflects, or the key epoch past the epoch it was materialized at.
    fn frontier_behind(&self) -> bool {
        self.known_rev > self.frontier_rev || self.epoch_owed()
    }

    fn fresh_call(&mut self) -> CallId {
        self.next_call += 1;
        self.next_call
    }
}
