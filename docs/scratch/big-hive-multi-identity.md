# big_hive multi-identity design

Status: Phase 1 design, for the lead's review. No source has been edited. Nothing here is built.
Owner: the automata lane (`stack/automata-72-multi-identity`, off `d1848272`).
Updated: 2026-11-28
Scope: one hive serving N full read/write individuals over one database. Builds on `big-hive-identity-privacy.md` (the decisions) and `big-hive-known-problems.md` (P9).

Line references are to this tree, and to the keyhive fork at rev `d0e93ac` (`keyhive_core` 0.12.3, the rev `big_hive` builds against, in `~/.cargo/git/checkouts/keyhive-a06ceed0eb8b6077/d0e93ac`) and the subduction fork at `e1de706`.

## Summary

The decided shape holds up against the code, with five corrections and one structural consequence that the brief did not name. They are listed first because they change the plan.

1. **`kh_prekey_op` takes no individual column.** It holds signed, public operations keyed by `(individual_id, digest)`. Which operations a peer receives is already decided by reference from the Keyline-filtered event set (`Keyhive::prekey_ops_referenced_by`, keyhive.rs:2826). A column would duplicate the one shared copy and break `list_individuals`. The tables that need the column are `kh_key_pair`, `kh_content_key`, `kh_dek` and `kh_pending_event`, plus a new `kh_identity` table (section 2). `kh_content_heads`, `kh_cgka_op`, `kh_cgka_op_pred`, `kh_doc_epoch` and `kh_op_count` stay shared.
2. **A shared content-key cache breaks isolation by itself.** `Keyhive::try_decrypt_content_keyed` opens a document that is not loaded with any key the store has cached for the content, "without the document's CGKA group" (keyhive.rs:2411-2421), and its comment argues this is safe because the key is "one the replica already had". With N individuals over one `kh_content_key` that sentence is false: B would open what only A read. `load_content_keys` (keyhive.rs:2033) has the same reach on the write path. So `kh_content_key` must be per individual, and the law "B cannot open what only A read" needs a test that goes through this exact path (section 6).
3. **A connection as individual B must send only what B itself has standing over.** The Keyline graph is one shared copy, so `events_for_agent(peer)` returns everything the peer may see, including events about documents only A is a member of. Served on B's connection, that links A and B to the peer by timing and content. The rule is "a session as individual X is sent, and notified of, only events about resources X has standing over", the same two-sided test the sync policy already applies to trees (`KeylinePolicy`, `serves`). Section 4.
4. **One iroh endpoint per individual is forced, not optional.** `subduction_iroh::SessionPrincipal::Node` requires that the signer of the handshake is the endpoint's own key (`subduction_iroh/src/lib.rs`, `SessionPrincipal::check`), and `Shared` leaves the remote seeing our endpoint key as the QUIC peer on every individual's connection, which links them. Section 4.
5. **A Document machine is per (individual, document), not per document.** What an individual can decrypt differs (it joined later, or was granted less), so the materialized automerge doc differs; its writes carry its own actor (hub law 12) and its own signature. Sharing one machine across individuals would make isolation depend on every caller's care. The machines stay unchanged if the Hub's `DocId` names the pair. Section 3.

The structural consequence of 4 and 5 is that the Hub, the Document machines, the Write coordinator and the sync policy need almost no new code: the work is in the keyhive driver (N lazy instances), `keyhive_sqlite` (individual-scoped secrets), the Hive-facing directory and Slot (which currently assume one individual), and the Sessions machine (which keys its connected peers by peer alone).

---

## 1. Can `keyhive_core::Keyhive` serve N individuals?

**Answer: no, one instance serves one individual. Run N `Keyhive` instances over shared storage, one per individual, opened lazily, with the Keyline store and its lock shared between them.** One instance with a switchable `active` is a rewrite of the fork's core state.

### Why one instance cannot switch

`Keyhive` is `Arc<KeyhiveState>` (keyhive.rs:100-110) and the state bakes the individual in at construction:

| State | Line | Assumes one individual |
|---|---|---|
| `active: Active` (signer, `key_pairs`, own `IndividualState`) | 126 | the signing key and every secret are fixed fields; `Keyhive::id()` (275) is `active.id()` |
| `documents: HashMap<DocumentId, DocumentState>` | 137 | a document's `Cgka` is built as *our* leaf (`install_cgka_ops`, 4350: `me`, `secrets`), so a second individual needs its own `Cgka` of the same document: the key would have to be `(IndividualId, DocumentId)` |
| `unjoined`, `hydrated`, `evicted`, `complete` | 144-162 | per-replica views of what is loaded |
| `individuals` | 131 | seeded with `active.individual()` at `generate`/`open` (298-304, 380-382) |
| `pending_events` | 177 | the waiting events this replica ingested, loaded once at `open` (364) |
| `certificate_sets` | 177 | CGKA authorization cache |
| signing sites | 961, 1496, 1507, 1743, 1755, 2095, 2169, 2501, 4053 | each clones `self.active.signer` |
| `me = self.active.id()` | 3873, 4005, 4357 | which leaf a received CGKA operation belongs to, which prekey `add_self_to` uses |
| `adopt_all_cgka_secrets` | 4076 | adopts into `active.key_pairs` |
| `Keyhive::open` | 340 | `signer.verifying_key()` fixes the id; loads `store.load_key_pairs()` (349) as "every key pair this individual holds" |

Making all of that keyed by an acting individual changes `Active`, the document table, every signing site and the archive format. That is far from the fork's maintained surface, and the maintained upstream surface is exactly what the fork is trying to stay close to.

### N instances is already a supported shape

- `KeyhiveStore` (store.rs) is the seam, and its docs already say the state is per replica ("Every key pair this individual holds", line 79). A store handle scoped to one individual is a correct `KeyhiveStore` for one instance.
- `ForkAsync for Keyhive` (keyhive.rs:4838) builds a second instance that **shares the `Arc<Certificates<K>>`** (Keyline store, its insert lock `reconciled`, and the `cited` map; defined at 5248) and the store, with its own CGKA graphs. That is the precedent: two instances over one Keyline, one insert lock, separate in-memory CGKA.
- Coherence between instances is the same mechanism the driver already uses for "another process changed the rows": `Keyhive::evict` (3439) forgets a document and `hydrate` (3397) replays the stored CGKA operations with the instance's own secrets (3410-3413 re-reads the key pairs for an evicted document). In-process siblings are the same problem as another process, and the boundary already solves it with the epoch (`kh_doc_epoch`) and `evict`.

### What must change in the fork (`../keyhive`, one instrumentation-free commit)

1. **A sibling constructor** that opens an instance over the *same* `Arc<Certificates<K>>` as an existing one: `Keyhive::open_sibling(&self, signer, listener, store, csprng)`, built from `open` (340) the way `from_archive_sharing` (4220) builds a fork. It exists today only privately (`from_archive_sharing`), and `Certificates` is private (5248).
2. **The reconciliation warning** at keyhive.rs:1330 (`"the Keyline store changed outside this keyhive"`) fires when `reconciled` differs from the store version. With a shared `Certificates` the version is shared, so siblings do not trip it. If the lead prefers not to share `Certificates`, this warning becomes a false alarm on every individual switch, and `cited` falls back to store fetches; that is correct but slower. Recommendation: share.
3. **A doc fix** at keyhive.rs:280-288 ("must be the only writer to the store behind `keyline`") to say "only writers sharing this `Certificates`".
4. **The unloaded-document decrypt shortcut** (2411-2421) stays: it is correct once the store handle is individual-scoped. Add a test in the fork's store suite that a second store scope cannot read the first's cached key.

No change to `Active`, `Document`, the CGKA, or the archive.

### What in our storage seam assumes one individual (all of it, by file and line)

`keyhive_sqlite` (`src/keyhive_sqlite`):

| Site | Line | Assumption |
|---|---|---|
| `kh_key_pair` primary key `public_key` | migrations/001_init.sql:21 | one individual's secrets |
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
| `run`: `put_key_pairs(&new_keys)`, `write_pending`, `prekeys` | hive.rs:1008, 1156, 1032 | the running individual's secrets |
| `ops::serve` `SignBytes`, `ContactCard` | keyhive_driver/hive/ops.rs:259, 264 | "us" |
| `Executor::keyhive: SqliteKeyhiveStore` and `session(x)` | executor.rs:393, 535-565 | writes a plan's key pairs, content keys, pending events under no individual |
| `Translator { signer }` | translate.rs:182, 234, 247 | signs every commit and fragment as one key |
| `KeylineCatalog.us` | hub/catalog.rs:69, 124 | `effective_powers(self.us, ...)` |
| `Access::new` / `serving_as` | keyhive_driver/access.rs:221, 236 | the node's own individual versus a secretless one |
| `Slot`, `Active.primary`, `Slot::tell` | facade/net.rs:516-560 | "only the primary says standing" |
| `Hub::peers: BTreeMap<P, PeerRound>`, `peer_connected` assert | hub.rs:647, hub/peers.rs:26-39 | one connection per peer (P9) |
| `Sessions::peers: BTreeMap<P, L>` | big_automata/sessions/session.rs:133, 187-216, 236, 415, 454 | one default principal per peer |
| `Slot::rounds(peer)` | facade/net.rs:571 | finds the node by `sessions.of(peer)`, which is single |
| `KeyhiveBoundary` document table, prepared tokens, prekey count, Reopen | keyhive_boundary.rs | "the one keyhive instance" (module doc, line 1) |

---

## 2. The migration and lazy eviction

### Schema: migration `002_identity.sql` in `keyhive_sqlite`

`001_init.sql` is frozen by the migration-individual guardrail (`keyhive_sqlite/guardrails.toml`, `[migrations]`), so this is a new file. Tables of the shared copy do not change.

```sql
-- Who this database holds secrets for: the id only. The signing seed and the key-encryption
-- keys are the embedder's (secret_utils_rs, the host's store) and never enter the database.
CREATE TABLE kh_identity (
      identity_id BLOB PRIMARY KEY CHECK (length(identity_id) = 32)
) STRICT, WITHOUT ROWID;

-- kh_dek, kh_key_pair, kh_content_key, kh_pending_event are rebuilt with identity_id
-- leading the primary key:
--   kh_dek            PRIMARY KEY (identity_id, dek_id, dek_version)
--   kh_key_pair       PRIMARY KEY (identity_id, public_key)
--   kh_content_key    PRIMARY KEY (identity_id, doc_id, content_ref)
--   kh_pending_event  PRIMARY KEY (identity_id, digest)
```

Decisions inside it:

- **Leading `identity_id` in every key.** Every individual-scoped read is `WHERE identity_id = ?` served by the primary key; nothing scans another individual's rows.
- **The individual is in the AEAD associated data.** `row_aad(table, key)` (session.rs:112) today binds a sealed value to its row key. It gains the individual, so a sealed row copied to another individual's rows fails to open (defense in depth; the separate KEKs are what make an individual's secrets unopenable by another, below).
- **One KEK domain per individual.** `kh_dek` rows carry the individual, `KekSource` is asked per individual, so individual A's DEKs cannot be unwrapped by B's KEK. This is what makes "isolation even though they share one database" true cryptographically and not only by `WHERE`: a bug that reads B's rows as A fails to open, it does not leak.
- **`kh_prekey_op` unchanged** (correction 1). Its rows are public by construction. An individual's own prekey operations are found by `load_prekey_ops(own_id)` (store.rs trait, used by `Keyhive::open` at keyhive.rs:350). Prekey *secrets* are in `kh_key_pair`.
- **`kh_pending_event` per individual.** It is a per-instance list (`pending_events`, keyhive.rs:177, loaded at 364) and the driver's `write_pending` (hive.rs:1156) diffs the instance's list against the persisted one; one shared table with two instances would have one drop a digest the other still holds and the other resurrect it. Cost accepted: an event waiting on a dependency stays in the individual that ingested it until that individual next ingests, or a round re-delivers it. Pinned by a test (section 6).
- **`kh_content_heads` unchanged.** The heads are the tree's heads (public ciphertext heads); every individual records the same.

### Existing rows

None are carried over (operator, 2026-11-28: no backward compatibility). 002 drops the four tables and recreates them empty, with no legacy sentinel and no adoption step. A database written before 002 keeps its shared public rows (they are harmless) and holds no secrets: its individuals are registered again, with the seeds the embedder holds, which is `register_individual`.

### Eviction and in-flight keyhive transactions

The driver keeps `instances: Map<IndividualId, Cell<Kh>>`, each cell single-flight (an async once-cell, so two concurrent shared calls open an individual once). An instance is opened at first use and closed when idle.

**Open** reads three things (its key pairs, its own prekey operations, its pending events; keyhive.rs:340-377), unwraps its DEKs, expands the ed25519 key and verifies its stored prekey operations. It is a few queries; estimated 0.5 to 1 ms native (unmeasured, see section 5). Where the open happens matters:

- A *shared* call (hydrate, encrypt, decrypt, serve) opens the individual inline, before it starts. No transaction is open then (the machine promises it), so the open reads a committed snapshot like every other shared read.
- A *locked* operation opens the individual in `Command::Begin`'s handler **before** `db.begin_write()` and before `SharedTx::open` routes the stores. Opening a snapshot under an open writer is exactly what the routed handles exist to avoid on backends without concurrent readers (keyhive_driver.rs, "The locked path's transaction"). The instance is built with the routed handles, so its later reads go through the transaction while one is open.

**Close** is a machine decision, taken only at quiescence for that individual:

1. no locked operation queued or running (the exclusive lock is global, one writer);
2. no shared call in flight for that individual;
3. no prepared encryption of that individual waiting for its commit (a `Preparation` holds the instance's objects, hive.rs `State.prepared`);
4. the individual idle for `Config::identity_idle`.

Closing drops the instance and marks every document of that individual `NotLoaded` in the machine. Sessions of the individual do not pin it: a round's reads (`serve`) open it again at sub-millisecond cost, and the node signs its frames from the seed it holds (as `Access::serving_as` does today, keyhive_driver/access.rs:236), not from the instance.

**Reopen after a refused or failed locked operation** (law 2 of the boundary) becomes global: because the instances share one `Certificates` (section 1), a rollback erases certificates the shared `cited` map already holds, so every instance is dropped, not only the runner. This is the same semantics as today (a reopen forgets every document and every preparation, hive.rs:1503), widened from "the instance" to "all instances", at the price that one individual's refused membership change drops another individual's in-flight preparations (their commits are still in the rows; the durability law, driver doc, covers a reload). If this blast radius is unwanted, the alternative is not sharing `Certificates` (section 8, question 4).

**Cross-instance coherence.** When a locked operation of individual A commits and reports `moved` documents (hive.rs:1031-1040, `ops::moved_docs`), the driver evicts those documents in every *other* open instance, and the machine marks `(individual, doc)` `NotLoaded` for them. The next use hydrates from the rows with the instance's own secrets. A preparation by B at the old epoch fails its commit as stale (`if_epoch`, executor.rs:535-545) and is prepared again after the evict, which is the existing path.

---

## 3. The facade API

> Revised after operator feedback (2026-11-28). The first draft put an `IndividualHandle` object graph in front of the hive; this one follows `big_repo`'s service shape. The name `Individual` is approved and used throughout the document. What the code already says `identity` (the phase 1 `keyhive_sqlite` names `kh_identity`, `identity_id`, `for_identity`, `register_identity`, the migration file `002_identity.sql`; `Config::identity_seed`, `ensure_identity`, `Keyhive::identity()` in existing code) keeps that spelling here, and the rename of our own symbols is a mechanical commit in phase 3a.

### The name: individual

The key-holding agent a hive acts as is called an **individual**, and its id is the existing `keyhive_core::principal::individual::id::IndividualId`. Reasons:

- It is keyhive's own term for exactly this thing: an agent that holds a signing key and prekeys (`Individual`, `IndividualState`, `Active`, `IndividualId`, `kh_prekey_op.individual_id`). No new type is needed, which matters under the symbol-proliferation rule: `IndividualId` is already in every signature that matters.
- `principal` is taken, and means something wider. In keyhive, `Principal` is the enum of individual, group and document (`keyhive_core::principal`); an argument `principal: Principal` would let a group or a document "act", which cannot sign. The big_hive code already uses `principal` for the *remote* side of grants (`Partitions::peer`, "the part-store principal of a keyhive principal") and subduction's `Session(remote, local)` calls our side the principal. Reusing the word for the acting side would make three meanings of one word in one call.
- `identity` (the first draft) overloads `Config::identity_seed`, `Keyhive::identity()` (the secrets a freshly generated individual hands the caller) and "node identity" in the net layer.
- `NodePrincipal` ties the concept to a node, but the design needs the opposite: one node (process) holds many individuals, and an individual per drawer is the unit.

So: *the hive acts as an individual*; a *principal* stays what keyhive means by it (who is granted something); an *individual* is not a type.

### What `big_repo` does

`BigRepo` (`src/big_repo/lib.rs`) is one shared service object. Every operation is a flat method on it that takes everything it needs as an argument; the stores and the individual come out as accessors; the one local individual is fixed at `boot`:

```rust
pub async fn boot(config: Config) -> Res<(Arc<Self>, BigRepoStopToken)>;       // config.node_identity_seed
pub fn local_peer_id(&self) -> PeerKey;
pub fn local_keyhive_contact_card(&self) -> ContactCard;
pub async fn receive_keyhive_contact_card(&self, card: &ContactCard) -> Res<BigKeyhiveAgent>;
pub async fn keyhive_agent_for_peer(&self, peer_id: PeerKey) -> Res<Option<BigKeyhiveAgent>>;
pub async fn create_doc(self: &Arc<Self>, initial: Automerge) -> Result<BigDocHandle, CreateDocError>;
pub async fn create_doc_with_parents(self: &Arc<Self>, initial: Automerge, parents: Vec<BigKeyhiveAuthority>) -> ...;
pub async fn get_doc(self: &Arc<Self>, id: &DocumentId) -> Res<DocLookup<BigDocHandle>>;
pub async fn grant_doc_access(self: &Arc<Self>, doc_id: DocumentId, principal: impl Into<BigKeyhiveAuthority>, access: Access) -> Res<()>;
pub async fn add_admin_member_to_doc(self: &Arc<Self>, doc_id: DocumentId, member: impl Into<BigKeyhiveAuthority>) -> Res<()>;
pub async fn sync_doc_with_peer(&self, doc_id: DocumentId, peer_id: PeerKey) -> Result<SyncDocReceipt, SyncDocError>;
pub fn shared_part_store(&self) -> SharedPartStore;       // the stores, as accessors
pub fn database(&self) -> Database;
```

Multi-individual keeps that shape. The individual of the caller is not an object you hold; **it is the argument that says who is acting**, placed first after `self` where the operation signs or decrypts, and absent where the operation reads shared public state. `BigDocHandle` already carries its repo and its document, so it carries the acting individual too, and nothing else about it changes.

### The signatures, next to `big_repo`'s

| big_repo | big_hive today | big_hive with individuals |
|---|---|---|
| `boot(Config{node_identity_seed})` | `BigHive::open(&embedder, Config{identity_seed})` | `BigHive::open(embedder, Config)`: no individual; opens none |
| (fixed at boot) | (fixed at open) | `register_individual(&self, who: IndividualId) -> Result<(), KeyUnavailable>` |
| (one) | (one) | `individuals(&self) -> Vec<IndividualId>` |
| `local_peer_id() -> PeerKey` | `local_peer_id() -> Identifier` | removed: an individual's id is the id it was registered under |
| `local_keyhive_contact_card()` | `local_keyhive_contact_card()` | `local_keyhive_contact_card(&self, of: IndividualId) -> ContactCard` |
| `receive_keyhive_contact_card(&card)` | `receive_keyhive_contact_card(&card)` | `receive_keyhive_contact_card(&self, by: IndividualId, card: &ContactCard)` |
| `create_doc(initial)` | `create_doc()` | `create_doc(&self, by: IndividualId)` |
| `create_doc_with_parents(initial, parents)` | `create_doc_with_parents(parents)` | `create_doc_with_parents(&self, by: IndividualId, parents: Vec<Identifier>)` |
| `get_doc(&id)` | `get_doc(&id)` | `get_doc(self: &Arc<Self>, by: IndividualId, id: &DocumentId)` |
| `grant_doc_access(doc, principal, access)` | `grant_doc_access(doc, principal, access)` | `grant_doc_access(&self, by: IndividualId, doc: DocumentId, principal: Identifier, access: Power)` |
| `add_admin_member_to_doc(doc, member)` | (via `grant_doc_access`) | unchanged: a `grant_doc_access` at `Admin` |
| (revoke via keyhive handle) | `revoke_doc_access(doc, principal)` | `revoke_doc_access(&self, by: IndividualId, doc: DocumentId, principal: Identifier)` |
| `open_connection_iroh` / `accept_connection_iroh` | `serve()` then `ServingNode::connect/accept` | `serve(self: &Arc<Self>, as_: IndividualId) -> ServingNode<D>` (`serve_as` is gone) |
| `shared_part_store()`, `database()` accessors | `ServingNode::part_store()` | unchanged |
| `doc_head_state(id)` | `doc_head_state(&id)` | unchanged: it reads the tree and frontier, which are shared |
| (via keyhive handle) | `agent_access_on(agent, resource)`, `keyhive_events_for(agent)`, `doc_ids()` | unchanged: shared public reads |
| (none) | (none) | `individuals_with_access(&self, docs: &[DocumentId], at_least: Power) -> Vec<Vec<(IndividualId, Power)>>` |

`BigDocHandle<D>` gains `fn individual(&self) -> IndividualId` and acts as it: `with_document`, `edit` and the multi-document writes take no individual. Two handles on one document through two individuals are two handles on two machines (views, below). `ServingNode<D>` gains `fn individual(&self) -> IndividualId` where it had `identity()`.

What is *not* in the signature, deliberately: any "which of my individuals can see this document" tag. That is `individuals_with_access`, one Keyline snapshot over the local individuals and the given documents (the batched `effective_powers` the operator asked for), answered at use time.

### Key material comes from the embedder; the hive opens what it is handed

big_hive runs in the browser and does not have all the crypto it would need to mint keys, and the embedder already owns secrets (`secret_utils_rs` natively, the host's table in the browser, `Embedder::keks()` today). So the hive **never generates a key pair of an individual, a seed, or a KEK**; it asks for them:

```rust
pub trait Embedder: Send + Sync + 'static {
    type Db: SqliteDb;
    type Keks: KekSource + Clone;
    type Rng: rand::CryptoRng + rand::RngCore + Send + Sync + 'static;

    fn db(&self) -> Self::Db;
    fn clock(&self) -> Clock;
    /// Fresh randomness for keyhive (prekeys, leaf keys). Moves here from `Handle::start`'s
    /// `make_rng`, so the host decides where entropy comes from.
    fn rng(&self) -> Self::Rng;

    /// The seed of `who`, held by the embedder (in secret_utils_rs, a keyring, the host's store).
    /// The hive derives from it both signers the individual uses: keyhive's (certificates, CGKA
    /// operations, the prekey operations) and subduction's (sedimentree commits and fragments,
    /// handshakes), as it derives them from `identity_seed` today. It holds the seed only while
    /// the individual is open, and the seed never enters the database.
    fn seed(&self, who: IndividualId) -> BoxFuture<'_, Result<Seed, KeyUnavailable>>;
    /// The key-encryption keys that wrap `who`'s data-encryption keys: one source per
    /// individual (phase 1's scoped store). The same keys every time for the same individual.
    fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Self::Keks, KeyUnavailable>>;
}

/// 32 bytes, zeroed on drop; Debug prints nothing.
pub struct Seed(Zeroizing<[u8; 32]>);
```

- **`register_individual(who)`** is the only way an individual comes to exist in the hive. It asks the embedder for `seed(who)` and checks that the seed's verifying key is `who`, asks for its KEKs, and in one transaction writes the keyhive individual's prekey operations and secrets and the `kh_identity` row (id only; renamed with the type). It is idempotent: registering a registered individual changes nothing and does not ask for entropy. Prekeys are made with `Embedder::rng()` through keyhive's `Keyhive::generate`, which is how `ensure_identity` (facade.rs:872) does it now. The embedder decides how a new seed comes to be (a CLI generating and storing one in secret_utils_rs, a joiner minting a fresh per-drawer key); the hive is handed `IndividualId`s whose seeds it can ask for.
- **Open is lazy and asks again.** An individual's keyhive instance opens on first use (section 2) by asking `seed` and `keks` once more; it closes when idle and the seed is dropped with it. So a restart needs nothing handed to it: the embedder can answer for every individual in `individuals()`.
- **`KeyUnavailable`** (the keyring is locked, the seed is not there): the individual is not usable. Its views are unreadable, its writes fail with the typed error, its node does not serve; none of that is a crash, because it is an external condition. A `seed` that does not match `who` is a bug and panics.
- **A signer handle instead of a seed.** Keyhive is generic over its signer, so an embedder with a non-exportable key (a hardware token) is possible there, but subduction's node and the `Translator` sign with `MemorySigner` built from the seed today. A `Seed` is therefore the contract now; a signer-trait `Embedder::Key` is a later widening if a host needs it, and the `Seed` type is the only thing that would change. (Open question.)
- **`Embedder` is owned by the hive** (`open(embedder: E, ..)`, not `&E`), because opens happen long after `open` returns.

What this means for where a seed lives: **in the embedder's secret store, never in the hive's database.** With `secret_utils_rs` that is one keyring entry per individual under a service the embedder picks (for example `("big_hive", "seed/<individual hex>")`, and `("big_hive", "kek/<individual hex>")`, created with `get_or_create_secret`); in the browser it is the host's own `secret` table, as `big_hive_web/embedder.rs` keeps `identity_seed` and `kek` today, now keyed by individual. The database holds ids and sealed per-individual secrets, so a database file alone, even with its rows, opens nothing.

The hierarchy of individuals (which belongs to which user or device, the DID layer) is above the hive: the hive needs *register, list, open-as*, which is exactly `register_individual`, `individuals`, and the `by` argument.

### How an individual reaches the machines: views

The machines name a document by `DocId`, a hive-local `u64` that "nothing outside the database carries" (facade/directory.rs module doc). **A `DocId` becomes the name of a view: a (keyhive document, acting individual) pair**, allocated by the directory when a handle opens it. The Document machine, the Write coordinator and the Hub keep keying everything by `DocId`; their laws (one Document per id, windows, catch-up bounds, actor safety) hold per view with no change.

What changes is what `names(view)` returns (`translate::DocNames` gains the individual) and who resolves a view:

| Consumer | Today | With views |
|---|---|---|
| `Cipher::prepare_encrypt(doc, ..)`, `decrypt(doc, ..)` (cipher.rs:265) | the one keyhive | the driver resolves `names(view).individual` and uses that instance |
| `Translator::plan` signer (translate.rs:182, 234, 247) | one `SubductionSigner` | looked up by `names(write.doc).individual` from the seeds of open individuals |
| `ActorBase` (hub.rs law 12, `Config::actor_base`) | `Fn(DocumentId)` | `Fn(IndividualId, DocumentId)`; the base actor is per view, derived actors per view, so no actor is ever shared across individuals |
| `Executor` plan (executor.rs:393, 535-565) | `session(x)` unscoped | `CommitPlan` carries the individual (all writes of a plan are one individual's, asserted); `session_as(individual)` |
| `KeylineCatalog::readable` (hub/catalog.rs:124) | `effective_powers(self.us, subjects)` | per view: batched per individual in one snapshot |
| Change feed (`Directory::doc_of(tree)`) | one `DocId` per tree | fans a tree row to every *running* view of the document |
| Frontier object (`frontier_key(DocumentId)`, directory.rs:49) | per document | stays per document: the local record that the tree's content is materialized up to here |

**Catch-up is not the hive's policy.** The first draft chose one catch-up individual per document. The operator's answer: higher layers decide which drawers matter and need catching up; an individual is per drawer, drawers are the sync primitive, so the sync machines are per connection and a connection is per individual. So catch-up runs for the views of the individuals that have connections or open handles; the hive has no "which individual catches this document up" rule, and a document no running individual's view demands is not materialized. The Hub's feed reads readability per view, not per document.

### Documents that straddle drawers: one machine per view, or one per document

Drawers are not fully independent: one document is often visible to several of our individuals. That is the case the choice has to be judged on. The two candidates:

- **Per view** (recommended): a Document machine per (individual, document). The machine's individual is part of its name; it decrypts with that individual's keys, writes as that individual, and has that individual's actor.
- **Per document**: one machine per document; the acting individual is an argument of each operation (the service-shaped facade makes this callable: `edit(by, ..)`), and decryption uses whichever of our individuals holds the keys.

**What the per-document machine would have to do, and where it breaks**

1. **Reads would leak across individuals.** The materialized automerge document is the union of every change *any* of our individuals could decrypt. A handle opened through B reads that union, including changes only A could open (A joined earlier, or was granted history B was not). Filtering per reader means keeping which individual could open which change and rendering a different document per reader, which is a machine per individual under another name, and it is the isolation law ("B cannot read what only A was granted", law 3) broken by construction.
2. **B could not write.** A change names its causal predecessors, and keyhive encrypts it only if the writer holds the key of each predecessor content (`NoKeyForPredecessor`, keyhive.rs:2033 `load_content_keys`, and the per-individual content-key cache). The union document's heads include content only A has read, so a change authored through B depends on content B has no key for and cannot be encrypted. The union machine could write only as the individual that holds the heads' keys, which is not "the acting individual passed per operation".
3. **Two actors in one machine.** A machine has one `actor` (document.rs:427) and law 12 (safe actor) is stated per machine. A per-document machine would carry one actor and one derived-actor history per individual, and swap actors between transactions. Automerge permits that, but every rule of law 12 (the derived actor after an undecided commit, the nonce counter, restart) becomes per (document, individual) inside one machine, a change to the machine's state and to its model.
4. **One slow or locked individual stalls the document.** The machine's decrypt would be asked of individual X, whose keys may be unavailable (a locked keyring, `KeyUnavailable`); it would have to fall through to Y. Parking (a content whose key has not arrived) would become "no individual has it".

**What the per-view machine costs, with documents that straddle drawers**

- **Duplicate materialization.** A document visible to k individuals that all have it open is materialized k times: k automerge replicas in memory and k decrypts of every change. For the datum-sized documents drawers hold this is small per copy, and the cost is only for views that are *running*: a view starts when its individual has a handle on it or a connection demands it, and the Hub stops a view when it is evictable and unwanted (hub law 2, idle TTL). A document visible to all hundred of one user's individuals does not cost a hundred replicas unless a hundred individuals hold it open at once. The catch-up bound (`Config::catch_up`) caps the concurrent materializations the feed starts.
- **Cross-view propagation is the remote path.** A write through A is committed to the shared tree and reaches B's running view as a change-feed notice, like a change from a peer; B's machine already applies remote changes while its own writes are in flight (module docs, "What a write is now"). So B reads A's write after a local round (the feed), not in the same call. A caller that needs it can wait on `doc_head_state` (`frontier_rev == tree_rev`) as callers already do for peers. Read-your-writes holds per handle.
- **Two actors writing one document from one hive** is two machines with two actors, each safe by law 12 as written (the base actor includes the individual, section 3), and their changes merge like any two writers'. No cross-machine rule is needed.

**Superseded 2026-12-03 (operator): per document.** Under the operator's principle that local individuals are perfectly connected (content and
CGKA), the four objections below no longer hold: isolation between local individuals is a fail-closed standing check, not a requirement;
predecessor keys are usable by any authorized sibling; the actor is per write; decryption falls through to a sibling. The lag between
views is what forced it. See `big-hive-one-machine-per-document.md`. The original text follows.

**Recommendation (original, 2026-11): per view.** The per-document machine saves memory and decrypt work when k is large, but it cannot give the isolation law (1), cannot write as an individual that has not read the heads (2), and changes the actor law (3). The per-view machine pays k-fold materialization only for views that are open, leaves every machine law and its Quint model unchanged, and makes isolation structural (the individual is in the machine's name, not passed on each call). The service-shaped facade works with either: `get_doc(by, id)` returns a handle bound to the view of `by`, and the same signatures would drive a per-document machine if the operator prefers it.

If the k-fold cost proves real, the lever is not a shared machine but sharing the *decrypt* across views whose individuals hold the same keys for a content (one decrypt, k applies), which is an optimization behind `Cipher::decrypt` and does not change any machine or the facade. It is deferred until the census (`costs.rs`, phase 5) shows the decrypt dominating.


**How big_cabinet uses it.** A drawer is an individual. Its embedder part (secret_utils_rs entries) mints the seed and KEKs, and tells the hive `register_individual(who)`; it records the drawer-to-individual mapping itself (the hive stores no tag). It opens datums through `hive.get_doc(drawer.individual, &doc)`, hosts the drawer's remotes through `hive.serve(drawer.individual)`, lists known individuals at startup with `hive.individuals()` to find orphans, and answers "who of mine can see this document" with `hive.individuals_with_access(..)`. Its attribution gate reads the individual back out of the actor bytes (`ActorBase`) as it reads the node today.

---

## 4. Hub and net

### Keying: (local individual, peer)

The Hub is generic over a peer `P` and a principal `L` and already keys its *sessions* and *routes* by `(peer, principal)` (hub/peers.rs, `Interest` and `Sessions`). What is keyed by peer alone, and is P9:

1. `Hub::peers: BTreeMap<P, PeerRound>` and its assert (hub.rs:647, hub/peers.rs:38-39), the keyhive round state of a connection;
2. `Sessions::peers: BTreeMap<P, L>` and its assert (big_automata/sessions/session.rs:133, 187-189), "the principal of the session that exists toward a connected peer whatever anyone needs";
3. `Slot::rounds(peer)` and `Slot::node(principal)` (facade/net.rs:561-583), which find the node by the peer's session.

The change: **a connection is `(peer, principal)`** (here `principal` is subduction's word for our side, which is an individual of ours). `Sessions::peers` becomes a set of connected `(P, L)`, `peer_connected(peer, principal)` and `peer_disconnected(peer, principal)` take both, the per-peer cap (law 1) counts a peer's sessions across principals, `Hub::peers` is keyed `(P, L)`, `Rounds::round(peer)` becomes `round(peer, principal)` and `HubHandle::keyhive_changed` and `Peering::{Connected, Disconnected}` take the principal. `Slot::rounds` then finds the node by principal. About 40 lines of machine change plus the simulation and Quint updates; it **fixes P9**: one peer reaches each of our individuals independently. The cheap alternative, instantiating `P` as the pair `(local, remote)`, works and leaves `(P, L)` redundant (L is determined by P); the repo's breaking-change rule prefers the real change.

Standing is per view (section 3), so the "only one node may say it" rule (`Slot::tell`, facade/net.rs:549-552, `Active.primary`) disappears: each individual's views carry their own full-replacement `standing(view, eligible)`, whose sessions are all that individual's.

### Every individual is a full node; the secretless path goes

A relay is an always-available ordinary node: it writes, and relays and normal nodes talk through documents too. So there is one kind of individual and one kind of node. Phase 4 removes everything that exists only for a secretless individual:

- `BigHive::serve_as(seed)` and `Config::identity_seed` (replaced by `register_individual` and `serve(as_)`);
- `Access::serving_as` and the `Serving` struct (keyhive_driver/access.rs:200-246) and `serving_card` (the card of an individual with a prekey nobody holds): a node's card is its individual's real card, served by its keyhive instance, and its frames are signed by the instance's signer;
- `KeylinePolicy::serving_as` (sync/policy.rs; the `policy.serving_as(..)` branch at facade/net.rs:703-712) and the `primary` flag of `Peers`, `Active` and `Slot`: the policy is always "the requestor and this node's individual both hold `serves`-level standing";
- the relay-only e2e scene (`e2e/multi_individual.rs`) is rewritten over registered individuals, one of which holds only `Relay` standing in some documents and more in others.

A relay individual then holds the same seven prekeys and sealed rows as any other (about 2 KB, section 5). What makes a relay a relay is only what the Keyline grants it.

### One endpoint per individual versus shared endpoints

| | Endpoint per individual | Shared endpoint |
|---|---|---|
| Transport principal | `SessionPrincipal::Node`: signer == endpoint key, checked by `subduction_iroh` | must use `SessionPrincipal::Shared` |
| What a remote sees | an endpoint key that is the individual's own | one endpoint key across all our individuals: links them |
| Unlinkability (privacy doc: "no individual ... shared across drawers") | holds at the transport | broken at the QUIC layer, before keyhive |
| Cost | a socket, a home-relay connection and discovery publication per running node; a handshake per connection | one of each; handshake latency still paid per individual |
| Accepting side | audience (subduction `Audience::Known(peer id)`) equals the endpoint | needs a demux that reads the first frame and routes by audience |

**Recommendation, now approved: one endpoint per individual**, started lazily by `serve(as_)` and shut down on idle. The hive does not own endpoints: `ServingNode::connect/accept` take an open transport and the hive names the principal from the node's signer (facade/net.rs:34-38), so an embedder that wants a shared endpoint for individuals with no unlinkability requirement may use `Shared` and pay the correlation.

Cost of N running nodes is linear in running individuals, not registered ones: a drawer with no remote wanted starts no endpoint.

### Rounds and the content path per individual

- **Rounds.** A connection as individual X runs the keyhive protocol over an `Access` bound to X: `sign_bytes` and `ContactCard` served from X's instance, `events_for_agent(peer)` as below. `ServeRequest` gains the individual (`keyhive_boundary` `serve.rs`, `Command::Serve`); `Handle::serve` resolves it. The session table is already per node (`Sessions::sibling`, access.rs:133).
- **The leak rule (operator-approved, strict).** `ops::serve` for `EventsForAgent` returns `events_for_agent(peer)` intersected with `events_for_agent(X)` (hash sets, `Keyhive::event_digests_for_agent`, keyhive.rs:3200): an event goes out on X's connection only if both the peer and X have standing over its resource. The same two-sided test gates `Command::Eligible`, so the live push of an event produced by individual A's operation is not delivered to a peer connected as B unless B has standing too. Receiving is unaffected.
- **Content path.** Already per node: the `PeerDriver` pulls "the one part of our own principal" from the peer and the outbox pulls trees by subduction pulls over the node's connection (facade/content.rs module doc); the part store keeps one group part per principal and the keyhive driver writes each principal's membership in the transaction that changes it (`write_parts`, hive.rs:1189), so all individuals' parts live in the one store with no change. The sync policy already requires both requestor and node individual to hold `serves`-level standing (`KeylinePolicy`, sync/policy.rs). Nothing to change beyond the principal being any registered individual.
- **Contact cards.** The card is per individual (`local_keyhive_contact_card(of)`). The out-of-band `receive_keyhive_contact_card(by, card)` runs as a locked operation under the acting individual; the prekey operation it stores is shared and public.

### Registering an individual

`register_individual` is `ensure_identity` (facade.rs:872-926) with the seed and the entropy taken from the embedder (section 3): `Keyhive::generate` over a `NoListener`, a scoped store and `Embedder::rng()`, `identity()` (keyhive.rs:406), then `put_key_pairs`, `append_prekey_ops` and the registry row in one transaction. A crash leaves all of it or none. The signing key of an individual is its keyhive key, its subduction signer and its automerge actor material (one seed, derived once), as the single individual is today.

---

## 5. Cost model

Estimates, with how each is pinned. Unmeasured numbers are marked; a `costs.rs` census test (the perf-investigation harness) pins them in phase 5.

**Measured (phase 5, `e2e/costs.rs`, debug build).** A registered individual holds about 630 bytes of heap in the hive. An individual whose instance is open holds about 250 KB, not the 5 to 15 KB estimated below: an instance of keyhive (its individual, prekeys, store handles, document tables) is that large, so the open set is what costs and `Config::idle` is the lever. Opening an individual cold costs the same number of allocations with 2 or 24 individuals registered (about 450, 5 ms), so it reads that individual's rows only. The estimates that follow are kept as the design's, and the numbers above replace them.

**Memory per idle individual.** Registered but not open: a `kh_identity` row on disk, and `IndividualId` (32 bytes) plus a once-cell in the driver map in memory: well under 1 KB. Open instance with no document loaded: `Active` (signer 64 B expanded, 7 prekey pairs at 64 B each from `Active::generate`, keyhive_core `principal/active.rs:106-146`, plus one 32 B leaf key per rotation), its `IndividualState` (7 signed `KeyOp`s, about 150 B each), the `individuals` map entry, the empty document tables, a `Capture` and an unused `MemoryCiphertextStore`, and the `Arc`/`Mutex` scaffolding: estimated 5 to 15 KB. Each hydrated document adds its `Cgka` and states, which is what the `Evict` machinery already bounds. Eviction after `identity_idle` returns an individual to the first figure. So the memory cost of N individuals is N times under 1 KB, plus the open set times roughly 10 KB, plus documents that are hydrated anyway.

**On disk per individual.** Seven sealed `kh_key_pair` rows (about 100 B each with nonce and DEK reference), seven `kh_prekey_op` rows (about 150 B), two `kh_dek` rows, one `kh_identity` row: about 2 KB, growing with leaf rotations (one 32 B secret per document write that rotates) and the `kh_content_key` cache, which is now per individual (a document read by two individuals holds two sealed keys per content; accepted, it is what isolation costs).

**Per-operation overhead.**
- Individual lookup in the driver map: one hash lookup under a short mutex, tens of nanoseconds, plus an async once-cell poll that is ready when the instance is open. No allocation on the hot path.
- View resolution (`names(view).individual`): one read of the directory's `RwLock<BTreeMap>`, already paid for `names(doc)` today.
- Machine keys widen from `DocId` (8 bytes) to `(IndividualId, DocId)` (40 bytes) for the document-load table and prekey counts; a `BTreeMap` compare over 40 bytes instead of 8, negligible next to the keyhive call it gates.
- Intersection in `serve` (`events_for_agent(peer)` against `events_for_agent(X)`): the second set is the same cost class as the first. A round is rare relative to writes; if profiling shows it, cache X's set per `total_op_count`.
- Cold open of an individual: a few reads, a DEK unwrap, ed25519 expansion, verification of seven prekey operations; estimated 0.5 to 1 ms native, a few ms on the OPFS backend. Paid on first use and after idle eviction.
- Readability for the Hub: `effective_powers(individual, docs)` today is one snapshot for one audience (keyline_sqlite/store.rs:210). With N local individuals the catalog asks per view; the cost per feed batch is linear in the views asked. A matrix form (`effective_powers(audiences, docs)` in one snapshot, new in `keyline_sqlite`) serves `individuals_with_access` and the catch-up choice in one read. Recommended in phase 3.

---

## 6. Laws and tests

Each law is stated as a test the suite carries after phase 5. Tests are in-crate (`src/big_hive/e2e/multi_individual.rs` extended, and unit suites in the touched crates), nextest, no cargo integration tests, no skips.

### Laws

1. **Unlinkability.** After any sequence of operations over one database with individuals A and B: the sets of {signing key, prekey public keys, leaf keys, automerge actor ids (every actor of every document, base and derived), endpoint keys} are pairwise disjoint between A and B. Checked structurally: read every `kh_key_pair` public key per individual from the rows, every actor from the live machines and the persisted changes, every subduction session principal, and assert no overlap.
2. **Isolation at the store.** A store scoped to A returns none of B's `kh_key_pair`, `kh_content_key`, `kh_dek` or `kh_pending_event` rows, for any call; a sealed row of B copied under A's id does not open (AAD and KEK); and with B's KEK unavailable, B's rows cannot be read at all. Property test over generated interleavings of puts for two scopes, in the style of `keyhive_sqlite/suite/differential.rs`.
3. **Isolation through keyhive.** With A holding a key B never had: B's instance cannot decrypt A's content in a *loaded* document (CGKA) **nor in an unloaded one** (the keyhive.rs:2411 shortcut, which only a scoped content-key cache makes sound), and B's write naming A-only content as a predecessor fails with `NoKeyForPredecessor`. The test grants D to A only, has A write and read, then has B (same database, D registered) try both paths.
4. **Writes sign as the acting individual.** Every commit and fragment a view writes verifies under its individual's key and no other; every keyhive certificate and CGKA operation a locked operation issues is signed by the acting individual.
5. **No cross-individual send.** On a connection as B, no event outbound or pushed is about a resource B lacks standing over, even when the peer has standing and A's operations produced it. Observed by a relay-observer peer that records every frame it receives (the multi-hive relay observer the privacy doc calls for): nothing a B-connection delivers names an individual of ours other than B, a prekey of ours other than B's, or a document B cannot read.
6. **Coherence.** A locked operation by A that moves D's epoch makes B's loaded D `NotLoaded`; B's next prepared write on D at the old epoch is stale, and succeeds after the evict (extends boundary laws 1, 10, 14 to per-individual).
7. **Closing is safe.** An individual is never closed with a prepared encryption outstanding, a locked operation queued or running, or a call in flight; closing then calling again reopens from the rows with identical behavior (Quint model and conformance).
8. **P9.** One peer connected to two of our individuals holds two independent connections: separate rounds, separate standing, one's loss leaves the other (hub tests, `Sessions` laws 1-8 per `(peer, principal)`).
9. **Actor safety per view.** Hub law 12 holds per view; the actors of two individuals writing one document differ by construction (the base includes the individual), checked with one burst of concurrent writes from both.
10. **One database, one writer.** A refused locked operation of any individual reopens all instances and leaves every individual's rows exactly as committed (the conformance suite of the keyhive driver, run over two individuals).

### The e2e: two hives, two individuals each, crossing grants

`multi_individual.rs` gains a scene beside the relay one: hives H1 and H2, individuals `H1.a`, `H1.b`, `H2.a`, `H2.b`, four endpoints, links between every pair that needs one (through `Node`/`link`, e2e/nodes.rs). Script:

1. `H1.a` creates D1 and grants `H2.a` edit; `H1.b` creates D2 and grants `H2.b` read; `H2.a` creates D3 and grants `H1.b` edit. Cards are exchanged per individual pair.
2. Each individual writes through its handle; every grantee converges on the shared documents (heads and `doc_head_state`, never driven rounds).
3. Cross-reads that must fail: `H1.a` cannot get a readable D2 or D3; `H2.b` cannot write D2; `H1.b` and `H2.a` cannot read D1.
4. Linkage checks (laws 1 and 5): the relay-observer on each connection sees only its individual.
5. `individuals_with_access(D)` on H1 and H2 agree with the grants above.
6. Revocation: `H1.a` revokes `H2.a` from D1; `H2.a` stops reading the new content and H2's other individuals are unaffected.
7. **Restart** (`Node::restart`): shut both hives down and open on the same databases; no individual is open until used (assert the driver's open set is empty), then each individual reads and writes as before, with no handle held across the restart and no individual registry in memory beyond ids. Also restart with individuals in different states: one with a prepared write outstanding when the process dies (rows land or not; the rows decide), one with a pending event.
8. Legacy: a database created by the pre-002 build (a checked-in fixture, or a database built in the test by the previous migration set) adopts its individual and reads its documents.

Plus unit-level suites per phase (below): keyhive_sqlite scoped-store suite (laws 2, 3 at the store), keyhive_driver conformance over two individuals (laws 4, 6, 7, 10), Hub/Sessions `(peer, principal)` simulation (law 8), `costs.rs` census (section 5).

---

## 7. Phased implementation plan

Each phase is one or more commits, each green on `cargo clippy --all-targets --all-features -p <crate>`, `cargo nextest run -p <crate>` for the touched crates, `cargo x guardrails lint`, `cargo x guardrails api --all --check` and `nix flake check` for source formats. Instrumentation, pin bumps and fixes are separate commits (the forks move). Estimates are working days for one lane, including tests. Phases 0 and 1 are done (below); the rest wait for lane 73 (the frontier scope in the executor and sync) to land.

**Phase 0: fork (keyhive), done.** `Keyhive::open_sibling` over a shared `Certificates` (fork commit `eb9bb99`, branch `keyline/sibling-instances`), doc fix, one test; the pin bump in this repo is its own commit.

**Phase 1: `keyhive_sqlite` scoped secrets, done.** `002_identity.sql` (four tables rebuilt empty with `identity_id` leading the key, `kh_identity` id-only), `SqliteKeyhiveStore::new(db, individual, keks)` and `for_identity`, individual in every AAD, per-individual DEKs and KEKs, `register_identity`/`individuals`, and a suite of the isolation laws at the store. `big_hive` call sites pass its one individual. The `identity` naming is renamed with the type in phase 3.

**Phase 2: keyhive driver, done.** Built as one machine per individual under one loop, not as one machine keyed by individual, which is what the first draft proposed. The reason: every law of the boundary machine, its Quint model and its conformance graphs are about one keyhive instance, and they stay exactly true for each individual's machine, so the multi-individual part is only what spans machines.
- **The loop** (`keyhive_driver.rs`) owns a machine per individual (made when first asked, each numbering its calls from a range of its own), a lock arbiter (a locked operation of any machine starts only with no keyhive call of any machine out, and while one waits or runs no other machine issues a command), and the names of the views (a `DocId` is a keyhive document as one individual reads and writes it, `Handle::name_doc(doc, keyhive_doc, who)`). Every operation that signs or decrypts names `by`: `membership`, `ingest`, `found_document`, `found_group`, `receive_contact_card`, `serve`, `session_opened`.
- **The hive** (`keyhive_driver/hive.rs`) opens an instance per individual lazily and single-flight, over its own scope of the secret tables and the keyhive of any open instance as a sibling (`Keyhive::open_sibling`, fork commit `eb9bb99`), asking the embedder's `Individuals` for the key and key-encryption keys each time. A failed locked operation reopens every instance (`Hive::reopen`), and every machine that had one is told. An instance is closed when its machine is quiescent and idle for `Config::idle` (`Hive::close`).
- **The machine** (`keyhive_boundary`) gains `instance_lost` (what a reopen does to its memory of the instance, with no operation ending), `is_quiescent`, and `numbering_calls_from`. The Quint model has the `lost` event and the conformance graphs were regenerated with it (`graph`, `graphDecrypt`, `graphServe`, `graphLocked`); the conformance test replays it.
- **Coherence**: after a locked operation commits, the views of other individuals of every document it moved are evicted (the machine's existing `evict` path).
- **Laws in the driver tests** (`tests/individuals.rs`): 4 (an individual founds and grants as itself), 3 at the driver (an individual cannot use what only another holds), 6 (another's locked operation makes the instance reload), 7 (an instance is closed idle and never with a preparation outstanding), 10 (a refused locked operation reopens every instance).
- **Not changed in phase 2**: the facade still opened one individual (`Config::identity_seed`), through `Sole`, an `Individuals` of one; phase 3 replaced it.

**Phase 3: facade, done.**
- **3a** `keyhive_sqlite` says `individual` throughout (`kh_individual`, `individual_id`, `for_individual`, `register_individual`, `registered_individuals`; migration `002_individual.sql`). The facade is service-shaped: `BigHive::open(Arc<E>, Config)` opens no individual; `register_individual(who)`, `individuals()`, and `by`/`of`/`as_` on `create_doc`, `create_doc_with_parents`, `get_doc`, `grant_doc_access`, `revoke_doc_access`, the group calls, `receive_keyhive_contact_card`, `local_keyhive_contact_card`, `keyhive_events_for` and `serve`. `Embedder` supplies `db`, `clock`, `rng`, `seed(who)` and `keks(who)`; `Seed` is zeroed on drop. `Config::identity_seed`, `local_peer_id`, `Sole` and `ensure_identity` are gone (registration is `Keyring::register`, the embedder's entropy and seed).
- **3b** A `DocId` names a view. `hive_document` has an `individual_id` column (migration 003 edited in place: no backward compatibility); the directory keeps `(document, individual) -> DocId`, `DocId -> (document, individual)` and each individual's views; `Directory` is `names(view)`, `document_of(tree)` and `views_of(tree)`; `DocNames.individual`; the Translator signs as `names(doc).individual` from a signer lookup; the executor takes a `Stores` lookup and `CommitPlan.individual`; `ActorBase(individual, document)`; the catalog asks `effective_powers` for the grid of `(view's individual, document)` in one snapshot; the change feed fans a tree row to every registered view; `Documents` is per node (`NodeDocs`), so a peer's tree is a view of the node's individual. `keyline_sqlite` gains `effective_powers(&[(audience, subject)])` and `members_of(&[subject])`; `individuals_with_access(docs, at_least)` is one `members_of` snapshot filtered by the registry, so its cost follows the documents' members and not the individuals held.
- **3c** The gates: `ops::serve` intersects `events_for_agent(peer)`, `event_hashes_for_agent(peer)` and `all_agent_events` with the serving individual's own events, and `Hive::eligible` asks for standing of both the session's principal and the local individual. Tests: `tests/individuals.rs::a_connection_as_one_individual_sends_and_notifies_only_what_both_may_see`, checked by mutation (with either gate off it fails; an end-to-end wire version of it passed with the gates off, because the peer did not ingest the withheld events for other reasons, so it was dropped as a vacuous test).
- **Done early from phase 4b** because `serve(as_)` needed it: `serve_as`, `Access::serving_as`, `serving_card`, `KeylinePolicy::serving_as` (the policy now always serves as its node's individual) and the `primary` flag are removed; the relay e2e (`e2e/multi_individual.rs`) runs over registered individuals. **Still phase 4a**: `Sessions`/`Hub::peers` keyed `(peer, principal)` (P9: one peer reaches one node of a hive at a time).
- **Noted deviations.** The hive keeps the subduction signer and key-encryption keys of an individual it has opened for the life of the hive (`Opened`), because the translator and executor read them synchronously at commit; the embedder is asked at each open, and a seed is dropped from the hive's own copies only with the hive. A hive that must forget a seed while it runs would put an async lookup in the translator and executor. `Embedder` is held as `Arc<E>` so a host can keep its own handle.

**Phase 4: hub and net, 3 d.**
- 4a `Sessions` and `Hub::peers` keyed `(peer, principal)`; `Rounds` and `Peering` take the principal; simulations and Quint (`big_automata/sessions`) updated; P9 law test; remove the assert.
- 4b `Slot` and `Peers` per individual: `serve(as_)`; delete `serve_as`, `Access::serving_as`, `serving_card`, `KeylinePolicy::serving_as` and the `primary` flag; the relay e2e rewritten over registered individuals.

**Phase 5: laws and e2e, 3 d.** The two-hive scene, laws 1, 5, 8, 9 in e2e, restart cases, `costs.rs` census (memory per idle individual, cold-open time), a stress run of the existing stress harness with two individuals (heavy lease: one run, no seed sweep), and `big-hive-known-problems.md` P9 moved to resolved.

**Remaining: about 14 days across phases 2 to 5.** The risk is concentrated in 2c (the boundary machine and its Quint model) and 3b (views); both are widenings of an existing key, not new states, which is why they are placed after the mechanical threading and before anything user-visible.

---

## 8. Settled, and open

**Settled by the operator (2026-11-28):** the name is `Individual`; no backward compatibility, no legacy adoption (migration 002 rebuilds empty); seeds and KEKs are the embedder's through `secret_utils_rs` and never enter the database; the hierarchy of individuals (DID layer) is above the hive, which needs only register, list and open-as; catch-up is not the hive's policy (it runs per individual's connections); plan for hundreds of individuals and batch `effective_powers`; one endpoint per individual; every individual is a full node (no secretless relay path); shared Keyline `Certificates` between instances, strict gating of what a connection sends, and pending events per individual.

**Still open (reported, not decided):**

1. **Per-view or per-document machines, for documents that straddle drawers** (section 3). I recommend per view (the individual is in the machine's name; isolation, predecessor keys and actor safety hold by construction) at the price of k-fold materialization for the views that are open. The facade supports either; this is the operator's call.
2. **A seed handle or a signer handle.** The contract is `Seed` (the hive derives keyhive's and subduction's signers from it). A host with a non-exportable key would need a signer trait through `Embedder`, and subduction's node and the `Translator` (both `MemorySigner`) would have to be generic over it. Worth doing only when a host needs it.
3. **A locked individual.** `Embedder::seed`/`keks` can fail (`KeyUnavailable`): the design makes the individual unusable (its views unreadable, writes typed errors, node not serving), not a crash. Confirm, since the error-handling rule would otherwise make it a panic.
4. **Retiring an individual.** Dropping its rows (`kh_key_pair`, `kh_content_key`, `kh_dek`, `kh_pending_event`, `kh_identity`) is the forward-secrecy lever the privacy doc names. Is `retire_individual` part of this work or of big_cabinet's drawer deletion? It is one transaction; it needs a decision on documents the individual founded.
5. **The wait for a pending event** in the individual that ingested it (until that individual next ingests or a round redelivers it), accepted with the decision.
6. **Gating policy hook.** The strict rule changes what a connection as B sends (a no-op for one individual). If individuals of one drawer family should ever share some documents with a peer through both, that needs a policy hook.
7. **Shared endpoints.** One per individual is the default and what the transport enforces for node principals; is there a class (several relays of one operator) for which the embedder may use `SessionPrincipal::Shared`?
8. **The brief's table list** included `kh_prekey_op`; the design leaves it shared and public (summary, correction 1).
