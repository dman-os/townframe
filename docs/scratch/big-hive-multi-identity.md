# big_hive multi-identity design

Status: Phase 1 design, for the lead's review. No source has been edited. Nothing here is built.
Owner: the automata lane (`stack/automata-72-multi-identity`, off `d1848272`).
Updated: 2026-11-28
Scope: one hive serving N full read/write identities over one database. Builds on `big-hive-identity-privacy.md` (the decisions) and `big-hive-known-problems.md` (P9).

Line references are to this tree, and to the keyhive fork at rev `d0e93ac` (`keyhive_core` 0.12.3, the rev `big_hive` builds against, in `~/.cargo/git/checkouts/keyhive-a06ceed0eb8b6077/d0e93ac`) and the subduction fork at `e1de706`.

## Summary

The decided shape holds up against the code, with five corrections and one structural consequence that the brief did not name. They are listed first because they change the plan.

1. **`kh_prekey_op` takes no identity column.** It holds signed, public operations keyed by `(individual_id, digest)`. Which operations a peer receives is already decided by reference from the Keyline-filtered event set (`Keyhive::prekey_ops_referenced_by`, keyhive.rs:2826). A column would duplicate the one shared copy and break `list_individuals`. The tables that need the column are `kh_key_pair`, `kh_content_key`, `kh_dek` and `kh_pending_event`, plus a new `kh_identity` table (section 2). `kh_content_heads`, `kh_cgka_op`, `kh_cgka_op_pred`, `kh_doc_epoch` and `kh_op_count` stay shared.
2. **A shared content-key cache breaks isolation by itself.** `Keyhive::try_decrypt_content_keyed` opens a document that is not loaded with any key the store has cached for the content, "without the document's CGKA group" (keyhive.rs:2411-2421), and its comment argues this is safe because the key is "one the replica already had". With N individuals over one `kh_content_key` that sentence is false: B would open what only A read. `load_content_keys` (keyhive.rs:2033) has the same reach on the write path. So `kh_content_key` must be per identity, and the law "B cannot open what only A read" needs a test that goes through this exact path (section 6).
3. **A connection as identity B must send only what B itself has standing over.** The Keyline graph is one shared copy, so `events_for_agent(peer)` returns everything the peer may see, including events about documents only A is a member of. Served on B's connection, that links A and B to the peer by timing and content. The rule is "a session as identity X is sent, and notified of, only events about resources X has standing over", the same two-sided test the sync policy already applies to trees (`KeylinePolicy`, `serves`). Section 4.
4. **One iroh endpoint per identity is forced, not optional.** `subduction_iroh::SessionPrincipal::Node` requires that the signer of the handshake is the endpoint's own key (`subduction_iroh/src/lib.rs`, `SessionPrincipal::check`), and `Shared` leaves the remote seeing our endpoint key as the QUIC peer on every identity's connection, which links them. Section 4.
5. **A Document machine is per (identity, document), not per document.** What an identity can decrypt differs (it joined later, or was granted less), so the materialized automerge doc differs; its writes carry its own actor (hub law 12) and its own signature. Sharing one machine across identities would make isolation depend on every caller's care. The machines stay unchanged if the Hub's `DocId` names the pair. Section 3.

The structural consequence of 4 and 5 is that the Hub, the Document machines, the Write coordinator and the sync policy need almost no new code: the work is in the keyhive driver (N lazy instances), `keyhive_sqlite` (identity-scoped secrets), the Hive-facing directory and Slot (which currently assume one identity), and the Sessions machine (which keys its connected peers by peer alone).

---

## 1. Can `keyhive_core::Keyhive` serve N individuals?

**Answer: no, one instance serves one individual. Run N `Keyhive` instances over shared storage, one per identity, opened lazily, with the Keyline store and its lock shared between them.** One instance with a switchable `active` is a rewrite of the fork's core state.

### Why one instance cannot switch

`Keyhive` is `Arc<KeyhiveState>` (keyhive.rs:100-110) and the state bakes the individual in at construction:

| State | Line | Assumes one individual |
|---|---|---|
| `active: Active` (signer, `key_pairs`, own `IndividualState`) | 126 | the signing key and every secret are fixed fields; `Keyhive::id()` (275) is `active.id()` |
| `documents: HashMap<DocumentId, DocumentState>` | 137 | a document's `Cgka` is built as *our* leaf (`install_cgka_ops`, 4350: `me`, `secrets`), so a second identity needs its own `Cgka` of the same document: the key would have to be `(IndividualId, DocumentId)` |
| `unjoined`, `hydrated`, `evicted`, `complete` | 144-162 | per-replica views of what is loaded |
| `individuals` | 131 | seeded with `active.individual()` at `generate`/`open` (298-304, 380-382) |
| `pending_events` | 177 | the waiting events this replica ingested, loaded once at `open` (364) |
| `certificate_sets` | 177 | CGKA authorization cache |
| signing sites | 961, 1496, 1507, 1743, 1755, 2095, 2169, 2501, 4053 | each clones `self.active.signer` |
| `me = self.active.id()` | 3873, 4005, 4357 | which leaf a received CGKA operation belongs to, which prekey `add_self_to` uses |
| `adopt_all_cgka_secrets` | 4076 | adopts into `active.key_pairs` |
| `Keyhive::open` | 340 | `signer.verifying_key()` fixes the id; loads `store.load_key_pairs()` (349) as "every key pair this identity holds" |

Making all of that keyed by an acting identity changes `Active`, the document table, every signing site and the archive format. That is far from the fork's maintained surface, and the maintained upstream surface is exactly what the fork is trying to stay close to.

### N instances is already a supported shape

- `KeyhiveStore` (store.rs) is the seam, and its docs already say the state is per replica ("Every key pair this identity holds", line 79). A store handle scoped to one identity is a correct `KeyhiveStore` for one instance.
- `ForkAsync for Keyhive` (keyhive.rs:4838) builds a second instance that **shares the `Arc<Certificates<K>>`** (Keyline store, its insert lock `reconciled`, and the `cited` map; defined at 5248) and the store, with its own CGKA graphs. That is the precedent: two instances over one Keyline, one insert lock, separate in-memory CGKA.
- Coherence between instances is the same mechanism the driver already uses for "another process changed the rows": `Keyhive::evict` (3439) forgets a document and `hydrate` (3397) replays the stored CGKA operations with the instance's own secrets (3410-3413 re-reads the key pairs for an evicted document). In-process siblings are the same problem as another process, and the boundary already solves it with the epoch (`kh_doc_epoch`) and `evict`.

### What must change in the fork (`../keyhive`, one instrumentation-free commit)

1. **A sibling constructor** that opens an instance over the *same* `Arc<Certificates<K>>` as an existing one: `Keyhive::open_sibling(&self, signer, listener, store, csprng)`, built from `open` (340) the way `from_archive_sharing` (4220) builds a fork. It exists today only privately (`from_archive_sharing`), and `Certificates` is private (5248).
2. **The reconciliation warning** at keyhive.rs:1330 (`"the Keyline store changed outside this keyhive"`) fires when `reconciled` differs from the store version. With a shared `Certificates` the version is shared, so siblings do not trip it. If the lead prefers not to share `Certificates`, this warning becomes a false alarm on every identity switch, and `cited` falls back to store fetches; that is correct but slower. Recommendation: share.
3. **A doc fix** at keyhive.rs:280-288 ("must be the only writer to the store behind `keyline`") to say "only writers sharing this `Certificates`".
4. **The unloaded-document decrypt shortcut** (2411-2421) stays: it is correct once the store handle is identity-scoped. Add a test in the fork's store suite that a second store scope cannot read the first's cached key.

No change to `Active`, `Document`, the CGKA, or the archive.

### What in our storage seam assumes one individual (all of it, by file and line)

`keyhive_sqlite` (`src/keyhive_sqlite`):

| Site | Line | Assumption |
|---|---|---|
| `kh_key_pair` primary key `public_key` | migrations/001_init.sql:21 | one identity's secrets |
| `kh_content_key` PK `(doc_id, content_ref)` | 001_init.sql:114 | one reader's keys |
| `kh_dek` PK `(dek_id, dek_version)` | 001_init.sql:9 | one KEK domain |
| `kh_pending_event` PK `digest` | 001_init.sql:126 | one instance's waiting list |
| `queries/key_pairs_all.sql`, `pending_events_all.sql`, `content_key_get.sql`, `dek_get.sql`, `dek_latest.sql`, `dek_insert.sql`, `deks_stale.sql`, `dek_rewrap.sql` | | unfiltered |
| `Session::load_key_pairs` / `put_key_pairs` | session.rs:189 / 415 | reads every row, writes under the one DEK |
| `Session::get_cached_content_key` / `cache_content_key` | session.rs:373 / 499 | |
| `Session::load_pending_events` / `put_pending_events` / `drop_pending_events` | session.rs:398 / 523 / 533 | |
| `secret.rs` `dek`, `dek_for_write`, `rewrap_deks` | secret.rs:166, 199, 242 | one KEK source per store |
| `SqliteKeyhiveStore::new(db, keks)` | store.rs:~63 | one `KekSource` |

`big_hive`:

| Site | Where | Assumption |
|---|---|---|
| `Config::identity_seed` | facade.rs (struct `Config`) | the one seed; `BigHive.us`, `BigHive.identity_seed` (340, 520) |
| `ensure_identity` | facade.rs:386, 872 | creates the one individual |
| `Handle::start(..., signer, ...)` | facade.rs:400, keyhive_driver.rs:400 | one signer |
| `Hive` / `State` | keyhive_driver/hive.rs:358, 488 | `State.keyhive: Kh`, one `capture`, one `persisted_pending`; `Hive.signer`, `Hive.store`, `Hive.routed_store` |
| `Hive::instance` / `reopen` | hive.rs:488 / 1491 | build and rebuild the one instance |
| `epoch`, `cached_key`, `store_key` | hive.rs:782, 794, 806 | read and write the driver-level (unscoped) store |
| `run`: `put_key_pairs(&new_keys)`, `write_pending`, `prekeys` | hive.rs:1008, 1156, 1032 | the running identity's secrets |
| `ops::serve` `SignBytes`, `ContactCard` | keyhive_driver/hive/ops.rs:259, 264 | "us" |
| `Executor::keyhive: SqliteKeyhiveStore` and `session(x)` | executor.rs:393, 535-565 | writes a plan's key pairs, content keys, pending events under no identity |
| `Translator { signer }` | translate.rs:182, 234, 247 | signs every commit and fragment as one key |
| `KeylineCatalog.us` | hub/catalog.rs:69, 124 | `effective_powers(self.us, ...)` |
| `Access::new` / `serving_as` | keyhive_driver/access.rs:221, 236 | the node's own identity versus a secretless one |
| `Slot`, `Active.primary`, `Slot::tell` | facade/net.rs:516-560 | "only the primary says standing" |
| `Hub::peers: BTreeMap<P, PeerRound>`, `peer_connected` assert | hub.rs:647, hub/peers.rs:26-39 | one connection per peer (P9) |
| `Sessions::peers: BTreeMap<P, L>` | big_automata/sessions/session.rs:133, 187-216, 236, 415, 454 | one default principal per peer |
| `Slot::rounds(peer)` | facade/net.rs:571 | finds the node by `sessions.of(peer)`, which is single |
| `KeyhiveBoundary` document table, prepared tokens, prekey count, Reopen | keyhive_boundary.rs | "the one keyhive instance" (module doc, line 1) |

---

## 2. The migration and lazy eviction

### Schema: migration `002_identity.sql` in `keyhive_sqlite`

`001_init.sql` is frozen by the migration-identity guardrail (`keyhive_sqlite/guardrails.toml`, `[migrations]`), so this is a new file. Tables of the shared copy do not change.

```sql
-- Who this database holds secrets for. One row per identity: the individual id, and the
-- signing seed sealed under that identity's own DEK, so the embedder keeps only KEKs.
CREATE TABLE kh_identity (
      identity_id BLOB PRIMARY KEY CHECK (length(identity_id) = 32)
    , sealed_seed BLOB NOT NULL
    , nonce BLOB NOT NULL CHECK (length(nonce) = 12)
    , dek_id TEXT NOT NULL
    , dek_version INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

-- kh_dek, kh_key_pair, kh_content_key, kh_pending_event are rebuilt with identity_id
-- leading the primary key:
--   kh_dek            PRIMARY KEY (identity_id, dek_id, dek_version)
--   kh_key_pair       PRIMARY KEY (identity_id, public_key)
--   kh_content_key    PRIMARY KEY (identity_id, doc_id, content_ref)
--   kh_pending_event  PRIMARY KEY (identity_id, digest)
```

Decisions inside it:

- **Leading `identity_id` in every key.** Every identity-scoped read is `WHERE identity_id = ?` served by the primary key; nothing scans another identity's rows.
- **The identity is in the AEAD associated data.** `row_aad(table, key)` (session.rs:112) today binds a sealed value to its row key. It gains the identity, so a sealed row copied to another identity's rows fails to open (defense in depth; the separate KEKs are what make an identity's secrets unopenable by another, below).
- **One KEK domain per identity.** `kh_dek` rows carry the identity, `KekSource` is asked per identity, so identity A's DEKs cannot be unwrapped by B's KEK. This is what makes "isolation even though they share one database" true cryptographically and not only by `WHERE`: a bug that reads B's rows as A fails to open, it does not leak.
- **`kh_prekey_op` unchanged** (correction 1). Its rows are public by construction. An identity's own prekey operations are found by `load_prekey_ops(own_id)` (store.rs trait, used by `Keyhive::open` at keyhive.rs:350). Prekey *secrets* are in `kh_key_pair`.
- **`kh_pending_event` per identity.** It is a per-instance list (`pending_events`, keyhive.rs:177, loaded at 364) and the driver's `write_pending` (hive.rs:1156) diffs the instance's list against the persisted one; one shared table with two instances would have one drop a digest the other still holds and the other resurrect it. Cost accepted: an event waiting on a dependency stays in the identity that ingested it until that identity next ingests, or a round re-delivers it. Pinned by a test (section 6).
- **`kh_content_heads` unchanged.** The heads are the tree's heads (public ciphertext heads); every identity records the same.

### Existing rows

A database written before 002 holds exactly one identity's secrets and no record of whose. SQL cannot derive the individual id (the rows are keyed by public key only). So:

1. 002 rebuilds the four tables copying every row with `identity_id = zeroblob(32)` (the *legacy* sentinel) and creates `kh_identity` empty.
2. `ensure_identity` (facade.rs:872, becomes `adopt`) runs at open when the legacy sentinel has rows: the embedder names the legacy identity once (`Config::legacy_identity_seed`, a migration-only field), the hive verifies the seed's individual has its prekey operations in `kh_prekey_op`, then in one transaction rewrites the sentinel rows to the identity, and inserts its `kh_identity` row (sealing the seed under its DEK). The DEKs, wrapped under the one existing KEK, are unchanged; `Embedder::keks(identity)` returns that same KEK for the legacy identity.
3. After adoption the config field is gone from the embedder's code path; the sentinel rows are empty and never read again.

If no big_hive database exists outside the repo's tests and dev machines, step 2 can be dropped and 002 can simply rebuild the tables empty. That is an open question (section 8), because dropping it removes a migration path nobody will exercise.

### Eviction and in-flight keyhive transactions

The driver keeps `instances: Map<IdentityId, Cell<Kh>>`, each cell single-flight (an async once-cell, so two concurrent shared calls open an identity once). An instance is opened at first use and closed when idle.

**Open** reads three things (its key pairs, its own prekey operations, its pending events; keyhive.rs:340-377), unwraps its DEKs, expands the ed25519 key and verifies its stored prekey operations. It is a few queries; estimated 0.5 to 1 ms native (unmeasured, see section 5). Where the open happens matters:

- A *shared* call (hydrate, encrypt, decrypt, serve) opens the identity inline, before it starts. No transaction is open then (the machine promises it), so the open reads a committed snapshot like every other shared read.
- A *locked* operation opens the identity in `Command::Begin`'s handler **before** `db.begin_write()` and before `SharedTx::open` routes the stores. Opening a snapshot under an open writer is exactly what the routed handles exist to avoid on backends without concurrent readers (keyhive_driver.rs, "The locked path's transaction"). The instance is built with the routed handles, so its later reads go through the transaction while one is open.

**Close** is a machine decision, taken only at quiescence for that identity:

1. no locked operation queued or running (the exclusive lock is global, one writer);
2. no shared call in flight for that identity;
3. no prepared encryption of that identity waiting for its commit (a `Preparation` holds the instance's objects, hive.rs `State.prepared`);
4. the identity idle for `Config::identity_idle`.

Closing drops the instance and marks every document of that identity `NotLoaded` in the machine. Sessions of the identity do not pin it: a round's reads (`serve`) open it again at sub-millisecond cost, and the node signs its frames from the seed it holds (as `Access::serving_as` does today, keyhive_driver/access.rs:236), not from the instance.

**Reopen after a refused or failed locked operation** (law 2 of the boundary) becomes global: because the instances share one `Certificates` (section 1), a rollback erases certificates the shared `cited` map already holds, so every instance is dropped, not only the runner. This is the same semantics as today (a reopen forgets every document and every preparation, hive.rs:1503), widened from "the instance" to "all instances", at the price that one identity's refused membership change drops another identity's in-flight preparations (their commits are still in the rows; the durability law, driver doc, covers a reload). If this blast radius is unwanted, the alternative is not sharing `Certificates` (section 8, question 4).

**Cross-instance coherence.** When a locked operation of identity A commits and reports `moved` documents (hive.rs:1031-1040, `ops::moved_docs`), the driver evicts those documents in every *other* open instance, and the machine marks `(identity, doc)` `NotLoaded` for them. The next use hydrates from the rows with the instance's own secrets. A preparation by B at the old epoch fails its commit as stale (`if_epoch`, executor.rs:535-545) and is prepared again after the evict, which is the existing path.

---

## 3. The facade API

`BigHive::open` takes no identity. Everything that decrypts or signs goes through an identity handle.

```rust
impl<D: SqliteDb> BigHive<D> {
    pub async fn open<E: Embedder<Db = D>>(embedder: &E, config: Config) -> Arc<Self>;

    /// New identity: fresh seed from the OS, its individual and prekeys, its kh_identity row,
    /// in one transaction. The embedder mints the KEK on first ask (see Embedder).
    pub async fn create_identity(&self) -> IdentityId;
    /// An identity from a seed the embedder holds (restore, a joiner's fresh drawer identity
    /// carried across processes). Idempotent.
    pub async fn import_identity(&self, seed: [u8; 32]) -> IdentityId;
    /// Every identity the database holds. Ids only: no keyhive is opened.
    pub fn identities(&self) -> Vec<IdentityId>;
    /// The handle through which that identity reads, writes and grants. Cheap: opens nothing.
    pub fn identity(self: &Arc<Self>, id: IdentityId) -> Result<IdentityHandle<D>, UnknownIdentity>;

    /// "Which of my identities can see D": one Keyline snapshot, the local identities against
    /// the given documents. Replaces any document-to-identity tag.
    pub async fn identities_with_access(
        &self,
        docs: &[DocumentId],
        at_least: Power,
    ) -> Vec<Vec<(IdentityId, Power)>>;

    // Not identity-scoped: documents the hive holds, convergence observables, Keyline reads.
    pub fn doc_ids(&self) -> Vec<DocumentId>;
    pub async fn doc_head_state(&self, doc: &DocumentId) -> Option<DocHeadState>;
    pub async fn agent_access_on(&self, agent: Identifier, resource: Identifier) -> Option<Power>;
    pub async fn shutdown(self: Arc<Self>);
}

impl<D: SqliteDb> IdentityHandle<D> {
    pub fn id(&self) -> IdentityId;
    pub async fn contact_card(&self) -> ContactCard;
    pub async fn receive_contact_card(&self, card: &ContactCard) -> Result<(), LockedError>;

    pub async fn create_doc(&self) -> Result<DocumentId, LockedError>;
    pub async fn create_doc_with_parents(&self, parents: Vec<Identifier>) -> Result<DocumentId, LockedError>;
    pub async fn get_doc(&self, id: &DocumentId) -> Result<DocLookup<BigDocHandle<D>>, Draining>;
    pub async fn grant_doc_access(&self, doc: DocumentId, to: Identifier, at: Power) -> Result<(), LockedError>;
    pub async fn revoke_doc_access(&self, doc: DocumentId, from: Identifier) -> Result<(), LockedError>;

    /// A node serving as this identity, on an endpoint of its own. Replaces `serve_as(seed)`.
    pub async fn serve(&self) -> ServingNode<D>;
}
```

- **`BigDocHandle` acts as the identity it was opened through.** `with_document`, `edit` and multi-document writes take no identity; the handle has one. Two handles on one document through two identities are two handles on two machines.
- **Reads decrypt, so `get_doc` through an identity that cannot read the document is refused** the way it is today (the document is `Ready`, its reads wait or are refused), per identity.
- **`serve_as(seed)` is removed.** A relay is an identity like any other (created or imported), delegated `Relay` only; the secretless path (`Access::serving_as`, `serving_card`, `KeylinePolicy::serving_as`) goes away. A relay identity then holds seven prekeys it never uses, which costs a few KB (section 5) and removes a second way to run a node. See section 8, question 6.
- **`Config::identity_seed` and `BigHive::local_peer_id` go.** `Config::actor_base` becomes `Fn(IdentityId, DocumentId) -> ActorId` (below). `Embedder::keks()` becomes `keks(&self, identity: IdentityId) -> Self::Keks`, which must return the same KEK for the same identity every time and may mint it on first ask; `create_identity` asks it before it writes the identity's DEKs.
- The browser host (`big_hive_web/worker.rs:269`, `embedder.rs:71-116`) is the one non-test caller of `Config::new(seed)`; it changes with this.

### How identity reaches the machines: views

The machines name a document by `DocId`, a hive-local `u64` that "nothing outside the database carries" (facade/directory.rs module doc). **A `DocId` becomes the name of a view: a (keyhive document, acting identity) pair**, allocated by the directory when a handle opens it or the Hub starts catch-up. The Document machine, the Write coordinator and the Hub keep keying everything by `DocId`; their laws (one Document per id, windows, catch-up bounds, actor safety) hold per view with no change.

What changes is only what `names(view)` returns (`translate::DocNames` gains `identity`) and who resolves a view:

| Consumer | Today | With views |
|---|---|---|
| `Cipher::prepare_encrypt(doc, ..)`, `decrypt(doc, ..)` (cipher.rs:265) | the one keyhive | the driver resolves `names(view).identity` and uses that instance |
| `Translator::plan` signer (translate.rs:182, 234, 247) | one `SubductionSigner` | looked up by `names(write.doc).identity`, from the same seeds as the keyhive signers (a signer map, filled when an identity opens) |
| `ActorBase` (hub.rs law 12, facade.rs `Config::actor_base`) | `Fn(DocumentId)` | `Fn(IdentityId, DocumentId)`; the Hub's base actor is per view, derived actors per view, so no actor is ever shared across identities (law, section 6) |
| `Executor` plan (executor.rs:393, 535-565) | `session(x)` unscoped | `CommitPlan` carries the identity (all writes of a plan are one identity's, asserted); `session_as(identity)` |
| `KeylineCatalog::readable` (hub/catalog.rs:124) | `effective_powers(self.us, subjects)` | per view: `effective_power(doc, view.identity)`; batched per identity in one snapshot |
| Change feed (Hub `feed`, `Directory::doc_of(tree)`) | one `DocId` per tree | fans a tree row to every *running* view of the document, and to one catch-up view if none runs (below) |
| Frontier object (`frontier_key(DocumentId)`, directory.rs:49) | per document | stays per document: it is the local record that "the tree's content is materialized up to here", valid for any identity |

**Catch-up identity.** The Hub's catch-up (stale readable documents get a Document that materializes and publishes a frontier) runs for one view per document, not one per local reader. The catalog chooses the identity: the one with the highest power over the document, ties by lowest id, preferring one that already has a running view. That keeps a document read by three local identities from being decrypted three times by the feed, and the frontier it publishes is the shared one. A handle opened through another identity starts its own view and hydrates from the tree on demand, which is what a handle open does today.

**Why not one machine for all identities of a document.** (a) The materialization differs by what each identity can decrypt, so the parked/blocked set differs; one machine would make a document's visible content depend on which identity opened it first. (b) Writes sign and carry the actor of the identity; a machine has one `actor` (document.rs:427, `Automerge::new().with_actor`, document/inputs.rs:283) and law 12 depends on it. (c) Isolation would rest on every call site passing the right identity instead of on the machine's identity being part of its name.

The cost is one extra materialization of a document for each additional identity that opens it at once, which the operator's own rule ("when several identities can see a document, the handle you act through picks") implies.

**How big_cabinet uses it.** A drawer is an identity: joining or creating a drawer calls `create_identity()` (or `import_identity` for a restored one) and records the drawer-to-identity mapping on its own side (the hive stores no tag). It opens datums through `hive.identity(id).get_doc(..)`, hosts the drawer's relays through `hive.identity(id).serve()`, lists drawers at startup from its own table and checks `hive.identities()` for orphans, and answers "who of mine can see this document" with `hive.identities_with_access(..)`. Its attribution gate reads the identity back out of the actor bytes (`ActorBase`) as it reads the node today.

---

## 4. Hub and net

### Keying: (local identity, peer)

The Hub is generic over a peer `P` and a principal `L` and already keys its *sessions* and *routes* by `(peer, principal)` (hub/peers.rs, `Interest` and `Sessions`). What is keyed by peer alone, and is P9:

1. `Hub::peers: BTreeMap<P, PeerRound>` and its assert (hub.rs:647, hub/peers.rs:38-39), the keyhive round state of a connection;
2. `Sessions::peers: BTreeMap<P, L>` and its assert (big_automata/sessions/session.rs:133, 187-189), "the principal of the session that exists toward a connected peer whatever anyone needs";
3. `Slot::rounds(peer)` and `Slot::node(principal)` (facade/net.rs:561-583), which find the node by the peer's session.

The change: **a connection is `(peer, principal)`.** `Sessions::peers` becomes a set of connected `(P, L)`, `peer_connected(peer, principal)` and `peer_disconnected(peer, principal)` take both, the per-peer cap (law 1) counts a peer's sessions across principals, `Hub::peers` is keyed `(P, L)`, `Rounds::round(peer)` becomes `round(peer, principal)` and `HubHandle::keyhive_changed` and `Peering::{Connected, Disconnected}` take the principal. `Slot::rounds` then finds the node by principal. This is about 40 lines of machine change plus the simulation and Quint updates, and it **fixes P9**: one peer reaches each of our identities independently. The cheap alternative is instantiating `P` as the pair `(local, remote)` and leaving the machines alone; it works and leaves `(P, L)` redundant (L is determined by P). The repo's breaking-change rule prefers the real change.

Standing is per view (section 3), so the "only one node may say it" rule (`Slot::tell`, facade/net.rs:549-552, `Active.primary`) disappears: each identity's views carry their own full-replacement `standing(view, eligible)`, whose sessions are all of that identity's.

### One endpoint per identity versus shared endpoints

| | Endpoint per identity | Shared endpoint |
|---|---|---|
| Transport principal | `SessionPrincipal::Node`: signer == endpoint key, checked by `subduction_iroh` | must use `SessionPrincipal::Shared` |
| What a remote sees | an endpoint key that is the identity's own | one endpoint key across all our identities: links them |
| Unlinkability (privacy doc: "no identity ... shared across drawers") | holds at the transport | broken at the QUIC layer, before keyhive |
| Cost | a socket, a home-relay connection and discovery publication per running node; a handshake per connection | one of each; handshake latency still paid per identity |
| Accepting side | audience (subduction `Audience::Known(peer id)`) equals the endpoint | needs a demux that reads the first frame and routes by audience |
| Code | what `serve_as` does today: one node, one endpoint | a demux in the embedder, plus principal checks |

**Recommendation: one endpoint per identity, started lazily by `IdentityHandle::serve()` and shut down on idle, which is what the brief stated and what the transport enforces.** Shared endpoints are an optimization for identities with no unlinkability requirement (several relay identities of one operator): the embedder may use `Shared` for those and pay the correlation. The hive does not care: `ServingNode::connect/accept` already take an open transport and the hive names the principal from the node's signer (facade/net.rs:34-38), so the choice is the embedder's.

Cost of N running nodes is linear in running identities, not in registered ones: a drawer with no connection wanted starts no endpoint. The hive has no endpoint count limit; the embedder has an open-file and relay-connection one, and big_cabinet should start a node only for drawers with a remote.

### Rounds and the content path per identity

- **Rounds.** A connection as identity X runs the keyhive protocol over `Access` bound to X: `sign_bytes` and `ContactCard` served from X's instance (or, for signing, X's seed), `events_for_agent(peer)` as below. `ServeRequest` gains the identity (`keyhive_boundary` `serve.rs`, `Command::Serve`); `Handle::serve` resolves it. The session table is already per node (`Sessions::sibling`, access.rs:133).
- **The leak rule (correction 3).** `ops::serve` for `EventsForAgent` returns `events_for_agent(peer)` intersected with `events_for_agent(X)` (hash sets, `Keyhive::event_digests_for_agent`, keyhive.rs:3200): an event goes out on X's connection only if both the peer and X have standing over its resource. The same two-sided test gates `Command::Eligible` (keyhive_driver.rs "Telling peers": a session's principal standing over the resource), so the live push of an event produced by identity A's operation is not delivered to a peer connected as B unless B has standing too. For a relay identity this is the existing `serves` rule. Receiving is unaffected (events we do not yet know B stands over arrive precisely because the sender knows).
- **Content path.** Already per node: the `PeerDriver` pulls "the one part of our own principal" from the peer and the outbox pulls trees by subduction pulls over the node's connection (facade/content.rs module doc); the part store keeps one group part per principal and the keyhive driver writes each principal's membership in the transaction that changes it (`write_parts`, hive.rs:1189), so all identities' parts live in the one store with no change. The sync policy already requires both requestor and node identity to hold `serves`-level standing (`KeylinePolicy`, sync/policy.rs). Nothing to change beyond the principal being any registered identity.
- **Contact cards.** The card is per identity (`IdentityHandle::contact_card`). The out-of-band `receive_contact_card` runs as a locked operation under the acting identity; the prekey operation it stores is shared and public.

### Identity creation and the keyhive `generate` path

`create_identity` is `ensure_identity` (facade.rs:872-926) with a random seed: `Keyhive::generate` over a `NoListener` and a scoped store, `identity()` (keyhive.rs:406), then `put_key_pairs` and `append_prekey_ops` plus the `kh_identity` row in one transaction. A crash leaves all of it or none. The signing key of the identity is its keyhive individual key, its subduction signer and its automerge actor material (one seed, derived once), exactly as the single identity is today.

---

## 5. Cost model

Estimates, with how each is pinned. Unmeasured numbers are marked; a `costs.rs` census test (the perf-investigation harness) pins them in phase 5.

**Memory per idle identity.** Registered but not open: a `kh_identity` row on disk, and `IdentityId` (32 bytes) plus a once-cell in the driver map in memory: well under 1 KB. Open instance with no document loaded: `Active` (signer 64 B expanded, 7 prekey pairs at 64 B each from `Active::generate`, keyhive_core `principal/active.rs:106-146`, plus one 32 B leaf key per rotation), its `IndividualState` (7 signed `KeyOp`s, about 150 B each), the `individuals` map entry, the empty document tables, a `Capture` and an unused `MemoryCiphertextStore`, and the `Arc`/`Mutex` scaffolding: estimated 5 to 15 KB. Each hydrated document adds its `Cgka` and states, which is what the `Evict` machinery already bounds. Eviction after `identity_idle` returns an identity to the first figure. So the memory cost of N identities is N times under 1 KB, plus the open set times roughly 10 KB, plus documents that are hydrated anyway.

**On disk per identity.** Seven sealed `kh_key_pair` rows (about 100 B each with nonce and DEK reference), seven `kh_prekey_op` rows (about 150 B), two `kh_dek` rows, one `kh_identity` row: about 2 KB, growing with leaf rotations (one 32 B secret per document write that rotates) and the `kh_content_key` cache, which is now per identity (a document read by two identities holds two sealed keys per content; accepted, it is what isolation costs).

**Per-operation overhead.**
- Identity lookup in the driver map: one hash lookup under a short mutex, tens of nanoseconds, plus an async once-cell poll that is ready when the instance is open. No allocation on the hot path.
- View resolution (`names(view).identity`): one read of the directory's `RwLock<BTreeMap>`, already paid for `names(doc)` today.
- Machine keys widen from `DocId` (8 bytes) to `(IdentityId, DocId)` (40 bytes) for the document-load table and prekey counts; a `BTreeMap` compare over 40 bytes instead of 8, negligible next to the keyhive call it gates.
- Intersection in `serve` (`events_for_agent(peer)` against `events_for_agent(X)`): the second set is the same cost class as the first. A round is rare relative to writes; if profiling shows it, cache X's set per `total_op_count`.
- Cold open of an identity: a few reads, a DEK unwrap, ed25519 expansion, verification of seven prekey operations; estimated 0.5 to 1 ms native, a few ms on the OPFS backend. Paid on first use and after idle eviction.
- Readability for the Hub: `effective_powers(identity, docs)` today is one snapshot for one audience (keyline_sqlite/store.rs:210). With N local identities the catalog asks per view; the cost per feed batch is linear in the views asked. A matrix form (`effective_powers(audiences, docs)` in one snapshot, new in `keyline_sqlite`) serves `identities_with_access` and the catch-up choice in one read. Recommended in phase 3.

---

## 6. Laws and tests

Each law is stated as a test the suite carries after phase 5. Tests are in-crate (`src/big_hive/e2e/multi_identity.rs` extended, and unit suites in the touched crates), nextest, no cargo integration tests, no skips.

### Laws

1. **Unlinkability.** After any sequence of operations over one database with identities A and B: the sets of {signing key, prekey public keys, leaf keys, automerge actor ids (every actor of every document, base and derived), endpoint keys} are pairwise disjoint between A and B. Checked structurally: read every `kh_key_pair` public key per identity from the rows, every actor from the live machines and the persisted changes, every subduction session principal, and assert no overlap.
2. **Isolation at the store.** A store scoped to A returns none of B's `kh_key_pair`, `kh_content_key`, `kh_dek` or `kh_pending_event` rows, for any call; a sealed row of B copied under A's id does not open (AAD and KEK); and with B's KEK unavailable, B's rows cannot be read at all. Property test over generated interleavings of puts for two scopes, in the style of `keyhive_sqlite/suite/differential.rs`.
3. **Isolation through keyhive.** With A holding a key B never had: B's instance cannot decrypt A's content in a *loaded* document (CGKA) **nor in an unloaded one** (the keyhive.rs:2411 shortcut, which only a scoped content-key cache makes sound), and B's write naming A-only content as a predecessor fails with `NoKeyForPredecessor`. The test grants D to A only, has A write and read, then has B (same database, D registered) try both paths.
4. **Writes sign as the acting identity.** Every commit and fragment a view writes verifies under its identity's key and no other; every keyhive certificate and CGKA operation a locked operation issues is signed by the acting identity.
5. **No cross-identity send.** On a connection as B, no event outbound or pushed is about a resource B lacks standing over, even when the peer has standing and A's operations produced it. Observed by a relay-observer peer that records every frame it receives (the multi-hive relay observer the privacy doc calls for): nothing a B-connection delivers names an identity of ours other than B, a prekey of ours other than B's, or a document B cannot read.
6. **Coherence.** A locked operation by A that moves D's epoch makes B's loaded D `NotLoaded`; B's next prepared write on D at the old epoch is stale, and succeeds after the evict (extends boundary laws 1, 10, 14 to per-identity).
7. **Closing is safe.** An identity is never closed with a prepared encryption outstanding, a locked operation queued or running, or a call in flight; closing then calling again reopens from the rows with identical behavior (Quint model and conformance).
8. **P9.** One peer connected to two of our identities holds two independent connections: separate rounds, separate standing, one's loss leaves the other (hub tests, `Sessions` laws 1-8 per `(peer, principal)`).
9. **Actor safety per view.** Hub law 12 holds per view; the actors of two identities writing one document differ by construction (the base includes the identity), checked with one burst of concurrent writes from both.
10. **One database, one writer.** A refused locked operation of any identity reopens all instances and leaves every identity's rows exactly as committed (the conformance suite of the keyhive driver, run over two identities).

### The e2e: two hives, two identities each, crossing grants

`multi_identity.rs` gains a scene beside the relay one: hives H1 and H2, identities `H1.a`, `H1.b`, `H2.a`, `H2.b`, four endpoints, links between every pair that needs one (through `Node`/`link`, e2e/nodes.rs). Script:

1. `H1.a` creates D1 and grants `H2.a` edit; `H1.b` creates D2 and grants `H2.b` read; `H2.a` creates D3 and grants `H1.b` edit. Cards are exchanged per identity pair.
2. Each identity writes through its handle; every grantee converges on the shared documents (heads and `doc_head_state`, never driven rounds).
3. Cross-reads that must fail: `H1.a` cannot get a readable D2 or D3; `H2.b` cannot write D2; `H1.b` and `H2.a` cannot read D1.
4. Linkage checks (laws 1 and 5): the relay-observer on each connection sees only its identity.
5. `identities_with_access(D)` on H1 and H2 agree with the grants above.
6. Revocation: `H1.a` revokes `H2.a` from D1; `H2.a` stops reading the new content and H2's other identities are unaffected.
7. **Restart** (`Node::restart`): shut both hives down and open on the same databases; no identity is open until used (assert the driver's open set is empty), then each identity reads and writes as before, with no handle held across the restart and no identity registry in memory beyond ids. Also restart with identities in different states: one with a prepared write outstanding when the process dies (rows land or not; the rows decide), one with a pending event.
8. Legacy: a database created by the pre-002 build (a checked-in fixture, or a database built in the test by the previous migration set) adopts its identity and reads its documents.

Plus unit-level suites per phase (below): keyhive_sqlite scoped-store suite (laws 2, 3 at the store), keyhive_driver conformance over two identities (laws 4, 6, 7, 10), Hub/Sessions `(peer, principal)` simulation (law 8), `costs.rs` census (section 5).

---

## 7. Phased implementation plan

Each phase is one or more commits, each green on `cargo clippy --all-targets --all-features -p <crate>`, `cargo nextest run -p <crate>` for the touched crates, `cargo x guardrails lint`, `cargo x guardrails api --all --check` and `nix flake check` for source formats. Instrumentation, pin bumps and fixes are separate commits (the forks move). Estimates are working days for one lane, including tests.

**Phase 0: fork (keyhive), 1.5 d.** `Keyhive::open_sibling` sharing `Certificates`, reconcile warning, doc fix, store-suite test for scoped caches. Pin bump in this repo as its own commit.

**Phase 1: `keyhive_sqlite` scoped secrets, 2.5 d.**
- 1a `002_identity.sql` (tables rebuilt, legacy sentinel, `kh_identity`), regenerate `sqlite/gen.rs`, update the guardrails migration hash. Suite stays green with a single scope.
- 1b `SqliteKeyhiveStore::scoped(identity, keks)` and `Session` scope; AAD gains identity; DEKs per identity; `KekSource` per identity.
- 1c laws 2 and 3-at-the-store, and the legacy adoption function with its test.

**Phase 2: keyhive driver, 4 d.**
- 2a Thread `Acting` (an `IdentityId`) through `Handle`, `Cipher`, `ServeRequest`, `LockedOp`, `KeyhiveRows`, `CommitPlan`, `Executor`, `DocNames`. One identity wired everywhere, behavior unchanged; the whole existing suite is the regression.
- 2b The instance map with single-flight lazy open; `Hive` per-identity `State`, `capture`, `persisted_pending`; global reopen; open before `Begin`.
- 2c The boundary machine: document table and prekey counts keyed `(identity, doc)`, evict of other identities' copies on `moved`, `Command::CloseIdentity` and `Config::identity_idle`. Quint model update (`keyhive_boundary/spec`), sim, conformance suite over two identities; mutants for "closes with a prepared write" and "does not evict the sibling".
- 2d Laws 4, 6, 7, 10 in the driver tests.

**Phase 3: facade, 4 d.**
- 3a Identity registry (`create_identity`, `import_identity`, `identities`), `IdentityHandle`, `Embedder::keks(identity)`, removal of `Config::identity_seed` and `local_peer_id`; migrate the 17 `Config::new` sites in `big_hive` and the browser host.
- 3b Views: directory `view(identity, doc)`, `DocNames.identity`, the Translator signer map, `ActorBase(identity, doc)`, catalog per view and the catch-up identity, feed fan-out to running views, `identities_with_access` and the `effective_powers` matrix in `keyline_sqlite`.
- 3c The notification and round gates (law 5 mechanism in `ops::serve` and `Eligible`).

**Phase 4: hub and net, 3 d.**
- 4a `Sessions` and `Hub::peers` keyed `(peer, principal)`; `Rounds` and `Peering` take the principal; simulations and Quint (`big_automata/sessions`) updated; P9 law test; remove the assert.
- 4b `Slot` and `Peers` per identity: `IdentityHandle::serve`, delete `serve_as`, `Access::serving_as`, `serving_card`, `KeylinePolicy::serving_as`, the `primary` flag; the relay e2e rewritten over identities.

**Phase 5: laws and e2e, 3 d.** The two-hive scene, laws 1, 5, 8, 9 in e2e, restart cases, `costs.rs` census (memory per idle identity, cold-open time), a stress run of the existing stress harness with two identities (heavy lease: one run, no seed sweep), and `big-hive-known-problems.md` P9 moved to resolved.

**Total: about 18 days across five phases, 8-10 commits in the stack** (Phase 0 is in another repo). The risk is concentrated in 2c (the boundary machine and its Quint model) and 3b (views); both are widenings of an existing key, not new states, which is why they are placed after the mechanical threading and before anything user-visible.

---

## 8. Open questions for the operator

These are reported, not decided. Where the code gives a lean it is noted; the operator's call stands.

1. **Where does an identity's signing seed live?** Proposed: sealed in the database (`kh_identity`), the embedder keeps only KEKs per identity. Alternative: the embedder holds seeds (as `Config::identity_seed` does today) and hands them in on `import_identity`/open, which keeps all private key material outside the database but makes the embedder own N seeds. The privacy doc says "secret material lives outside the database"; sealing under per-identity KEKs is consistent with it, but it is a choice.
2. **Who mints and holds the per-identity KEKs, and can an identity be locked?** `Embedder::keks(identity)` mints on first ask in my sketch. If the platform keyring can be locked per identity, opening an identity may fail: the design treats that as "the identity cannot read or write" (its views are unreadable, its node does not serve) and not as a crash. Confirm, since the error-handling rule would otherwise make it a panic.
3. **One Document machine per (identity, document)** (section 3), versus one per document with the acting identity swapped per operation. I recommend the former and consider the latter unsafe for decryption and actor reasons; flagging it because it is the largest structural choice and costs extra memory for documents opened through two identities at once.
4. **Share the Keyline `Certificates` between instances** (recommended; needs the fork's sibling constructor) or give each instance its own. Sharing makes a refused locked operation reopen every instance; not sharing keeps the blast radius to one identity but spams the reconcile warning, falls back to store fetches for `cited`, and bypasses the insert lock the fork documents.
5. **Which identity does catch-up run as** when several local identities can read a document: highest power, ties lowest id, preferring one already running (my proposal), or every identity that can read it, or only identities with a handle open (then nothing catches up for a drawer nobody has open).
6. **Relays as full identities.** This removes `serve_as`'s secretless path and costs a few KB per relay identity. If relays need to run at scale (thousands of identities on one database), the per-identity prekeys and KEK are overhead the secretless path avoided.
7. **Shared endpoints for some identities.** Recommended default is one endpoint per identity because the transport enforces it and unlinkability needs it; is there an identity class (several relays of one operator, say) for which `SessionPrincipal::Shared` is acceptable, so the embedder may use it?
8. **Deployed big_hive databases.** If none exist outside tests and dev machines, the legacy-adoption step in section 2 can be dropped and 002 can rebuild the tables empty. If one does, it needs the adoption path and a fixture.
9. **Retiring an identity.** Dropping its rows (`kh_key_pair`, `kh_content_key`, `kh_dek`, `kh_pending_event`, `kh_identity`) is the forward-secrecy lever the privacy doc names, and it is not in this design's scope. Is `retire_identity` part of this work or of big_cabinet's drawer deletion? It is small (one transaction) and the schema supports it, but it needs a decision on what it does to documents the identity founded.
10. **Pending events per identity** (as the brief said) leaves an event waiting in the identity that ingested it until that identity next ingests or a round redelivers it. The alternative, a shared table with every instance re-reading it after each locked operation, avoids the wait and costs a reload per operation. I follow the brief; flagging the wait.
11. **Notification and round gating (correction 3)** changes what a connection as B sends. For the existing single identity it is a no-op. If the operator wants a looser rule for identities of one drawer family (some documents deliberately visible to the peer through both), that needs a policy hook.
12. **Number of identities.** The design is linear in identities for readability and catch-up fan-out; it is comfortable at tens, and wants the `effective_powers` matrix and per-view batching at hundreds (a drawer per context). Is hundreds the target?
13. **The brief's list of tables** included `kh_prekey_op`; correction 1 says why I left it out. If the operator wants the column anyway (for example to make `list_individuals` mean "ours"), say so.
