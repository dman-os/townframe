# big_hive: one Document machine per document, implementation plan (stages 2-4)

Owner: the automata lane (lead).
Scope: the commit order and lanes for stages 2-4 of big-hive-one-machine-per-document.md.
Updated: 2026-12-03

Status: survey of `b9cf2db93` (design: `big-hive-one-machine-per-document.md`, read at its latest form on
`origin/stack/automata-167-facade-port-asks`, whose 7(a) keeps one keyhive instance per individual and makes the shared
key lookup internal). Stage 1 (the key lookup) is another lane's; stage 5 (census) is out of scope. Every `file:line` is at
`b9cf2db93`. Nothing here is decided beyond what the design doc decided: proposals are marked **Proposed**, and the
questions the code raises that the doc does not answer are in section 7.

## 0. What the survey found (read this first)

1. **The per-view assumption has exactly one root: `DocNames.individual`.** `DocId` names a view, and
   `Directory::names(doc)` (`src/big_hive/translate.rs:131-170`) answers the individual with it. Everything that "acts as
   the view's individual" reads it: the translator's signer (`translate.rs:240`), the sealed-row routing
   (`translate.rs:300,308`), `DocCommit.individual` (`translate.rs:327`, `executor.rs:237`) used to read the epoch through
   that individual's store (`executor.rs:932`), `KeylineCatalog::powers` (`hub/catalog.rs:135`), the keyhive driver's
   `Names` (`keyhive_driver.rs:1387`), the Hub's `Subject::Absent` match (`hub/driver.rs:1480`), the node's `NodeDocs`
   (`facade/directory.rs:422-436`) and `Naming` (`facade/content.rs:274,283`). Removing the field is the compiler-driven
   spine of the change.
2. **The Document machine is almost individual-free already.** It never mentions an individual: it has one `actor:
   ActorId` (`document.rs:583,1061`), one `awaiting_actor` (`:1095`) and one `retire_actor` (`:1098`), and the live
   automerge document is built `with_actor(self.actor)` (`document/inputs.rs:383`). What changes is the actor (per writer),
   a `by` on every write input, and the commands that leave for the cipher. Readability is already one bool fed by
   `epoch_moved(readable, epoch)` (`inputs.rs:204`).
3. **Frontier, tree, object and notification names are already per document** (`names_of`, `directory.rs:73-81`: tree,
   frontier and object are functions of the keyhive id). Today k views of one document write the *same* frontier row
   (k machines contend on `if_prior_rev`) and the Hub feed delivers k rows per tree change (`hub/driver.rs:1110`).
   Per-document is a simplification everywhere below the facade.
4. **The facade has no non-test consumer in this tree except `big_hive_iroh` and `big_hive_web`.** `big_cabinet`,
   `big_node`, `big_blobs`, `day_cli`, `daybook_*` run on `big_repo` at this base (their `get_doc(` hits are `big_repo`'s).
   The cabinet lane adapts on the port branch, so stage 3's cross-crate cost here is five call sites (section 5).
5. **Stage 4 is mostly absorbed by the flip.** The per-view fan-out (`Directory::views_of`, `DocDirectory::of`,
   `views_of_individual`) cannot survive the directory change, so it is deleted in the commit that flips the directory.
   What stage 4 proper deletes afterwards is small and is listed in 4. One thing that looks like cross-view machinery must
   **stay**: the keyhive driver's eviction of a sibling *instance's* loaded document (`keyhive_driver.rs:2412-2420,2441-2447`)
   is instance memory, and instances stay per individual under 7(a). Only the *Hub notification fan-out* of it collapses.

## 1. Commit order (each compiles and passes its tests)

A single crate is changed by three stages that all touch `facade.rs`, `hub*`, `translate.rs` and ~35 test files, so the
history is **preparatory commits that compile before the flip, one atomic flip, then cleanup**. The flip cannot be split
without a shim: the moment `get_doc` loses its individual the directory must be per document (a read has no individual to
pick a view with), and the moment the directory is per document `DocNames.individual` is gone.

| # | Commit | Compiles because | Lane |
|---|---|---|---|
| S1 | Node-scoped key lookup in the keyhive driver (other lane). Also extend with `Cipher::prepare_encrypt(doc, by, ..)`, `checkpoint(doc, ..) -> (by, Plain)` and `Unsealed.by`, on the driver side (see 6, lane K) | independent of facade | K |
| P1 | **Writes name their writer** (internal): `Edit`/`Work` carry `by`; Document actor per writer; `Command::PrepareEncrypt{by}`, `NewActor{by}`; Hub law 12 keyed `(doc, individual)`; coordinator `Entry{doc, by, work}`; `Catalog::writable(&[(DocId, IndividualId)])`; `Write.by`. Facade passes the handle's individual as `by`; the Hub asserts `by` is the view's individual (views still exist) | directory still per view, so `by == names(doc).individual` holds | P |
| P2 | **Quint model + conformance + sims** for P1 (the model's `Item` and the `PrepareEncrypt`/`NewActor` commands gain the writer; one new two-writer configuration; `regen`) | same commit as P1 if the conformance rig reads the real `Command`, so **P1 and P2 are one commit** | P |
| P3 | `Subject::Doc{by, doc}` in the Hub (`hub.rs:296`), interest and routes carry the owner like `Absent`/`Group`/`Part` already do | `by` = the view's individual, redundant now | P |
| F | **The flip** (stage 2 directory + stage 3 facade + the stage 4 deletions it forces): one `DocId` per document, `hive_document` per document, readable = some registered individual reads, `get_doc(&doc)`, reads take none, `edit/ingest/plan entries` take `by`, `Interest` as `by`, checkpoint/cover as an authorized individual, per-view fan-out deleted, ~35 test files migrated | all of it or none | F (+T) |
| C | Residual stage 4: lane eviction fan-out collapse, `Names.viewers` index, `viewers_agree`, `multi_individual.rs` waits to immediate reads, law 1 restated, module docs/ADR 066 amendment, `guardrails bless`, `cargo x sql gen` | after F | T |

P1+P2+P3 land on main before F starts; F rebases on S1. That order makes F the only commit that changes the facade API, so
the ~100 `edit(` / ~97 `get_doc(` test sites are edited once.

## 2. Stage 2: directory and Document machine per document

### 2.1 Directory (`src/big_hive/facade/directory.rs`, `translate.rs`, `sqlite/`)

- `DocNames` (`translate.rs:131-146`): **drop `individual`**. Doc comment "the names of one *view*" becomes "of one
  document". Update the `Directory` trait docs (`:151-169`).
- `Directory::views_of(tree) -> Vec<DocId>` (`translate.rs:168`) becomes `doc_of(tree) -> Option<DocId>`. Callers:
  `hub/driver.rs:1110` (feed rows: one row per tree instead of per view, `flat_map` becomes `filter_map`), `:1476` (the
  `Subject::Absent` availability: `find(|view| names(view).individual == by)` becomes `doc_of`, and "the individual's own
  view" disappears), `:1589` (startup scan), `hub/catalog.rs:158`, `e2e.rs:205-231` (`TestDirectory`), `e2e/hub_driver.rs:54`
  (`TestCatalog`), `sync/tests.rs:201-213` (`Docs`).
- `Index` (`directory.rs:83-96`): `views: BTreeMap<DocId,(DocumentId,IndividualId)>`, `docs: BTreeMap<DocumentId,
  BTreeMap<IndividualId,DocId>>`, `of` become `by_id: BTreeMap<DocId, DocumentId>` and `ids: BTreeMap<DocumentId, DocId>`.
  `insert` (`:105`), `known` (`:116`), `reserve` (`:241`: "hold in a view already" assertion `:244-249` becomes a plain
  `contains_key`), `register(keyhive, individual)` (`:194`) becomes `register(keyhive)`, `lookup(keyhive, individual)` (`:304`)
  becomes `lookup(keyhive)`, `holds`/`any_view` (`:315,324`) merge into `lookup`, `views_of_individual` (`:336`) is deleted
  (see risk R3 for its one user), `view_of` (`:358`) becomes `keyhive_of(doc)`, `load` (`:164`), `documents` (`:347`).
  `names_of(keyhive, individual)` (`:73`) becomes `names_of(keyhive)`. `NodeDocs.individual` (`:422-436`) is read only by
  `by_object` (`:428`), since `entitlement` and `local_state` read `names.keyhive` alone, so the field is deleted too.
- Module docs (`directory.rs:1-45`, `facade.rs:43-50`, `translate.rs:131-169`, `sqlite/migrations/003_hive_document.sql:1-12`)
  restate "a `DocId` names a document".
- **Schema, in place (design 7c)**: `003_hive_document.sql` drops `individual_id` and the composite `UNIQUE`; `keyhive_doc`
  becomes `UNIQUE`. `queries/documents.sql` and `queries/register_document.sql` (its `ON CONFLICT` target becomes
  `(keyhive_doc)`) change; regenerate `sqlite/gen.rs` (`cargo x sql gen`, `:228-233,349,442-444`); re-bless the migration hash
  in `guardrails.toml` (the `[migrations]` table) with `cargo x guardrails bless`. Writers of the row:
  `keyhive_driver/hive/ops.rs:785-815` (`write_name(tx, who, naming, founded)` loses `who`), its caller `hive.rs:2056`,
  `name_founded` `hive.rs:688`. Tests that count rows: `e2e/plans.rs:436,484`, `e2e/test2/founding.rs:389`, `e2e/nodes/sim/crash.rs:168`
  (these name the table only; unchanged).

### 2.2 Readability and writability (`hub/catalog.rs`, `facade.rs`)

- `Catalog::readable(&[DocId])` (`hub/driver.rs:~180`, impl `catalog.rs:163-190`) keeps its signature; its meaning becomes
  "some registered individual stands at `Read`". `powers` (`catalog.rs:130-142`) builds an `(individual, doc)` **grid of
  every registered individual** per doc if done naively, which is O(docs x individuals) (a hive of hundreds of individuals,
  the exact case `individuals_with_access` documents at `facade.rs:1426-1428`). **Proposed**: answer with
  `keyline.members_of(&subjects)` filtered to registered individuals, the way `individuals_with_access` already does
  (`facade.rs:1426-1450`), so the cost follows the members of the document. The catalog therefore needs a handle on the
  hive's `registered` set (`facade.rs:~870`, an `Arc<Mutex<BTreeSet<IndividualId>>>` shared into `KeylineCatalog::new`,
  `catalog.rs:94`).
- `Catalog::writable` becomes `writable(&[(DocId, IndividualId)])` (P1): the writer's own **current** effective power at
  `Edit`+ (`hub/driver.rs:190-198,715,~1030 unwritable`). It stays an effective-power grid of exactly the pairs asked, no
  members scan.
- The unwritable refusal for a write by an individual with no standing is the design's "write by an individual without
  standing is refused" (`PlanError::Denied { doc }`); no change of error type.
- **`register_individual` must re-read readability** (`facade.rs:1402`). Today a new individual changes nothing until a
  view is opened. Under per-document readability, registering an individual that Keyline already lists as a member
  (a grant to its key that arrived before the embedder registered it) flips `readable` of every document it stands over
  with no epoch move and no feed row. **Proposed**: `register_individual` reports the documents it newly makes readable
  through the same `EpochMoved` path (`hub/driver.rs` `epoch_moved`), computed by one `members_of`-style query. See R2.

### 2.3 Document machine (`src/big_hive/document.rs`, `document/*`)

All of this is P1, before the flip.

- `Start.actor: ActorId` (`document.rs:583`) is removed. **Proposed**: `Start.actor_of: ActorOf` (an
  `Arc<dyn Fn(IndividualId) -> ActorId + Send + Sync>`, deterministic: the Hub's base for `(doc, individual)` or the actor
  the Hub derived for it after an undecided commit, snapshotted at start). The machine "takes no randomness" and stays pure
  (the closure is a pure lookup), and the Quint model need not model a first-write actor handshake. The alternative
  (**Q1**) is to ask the Hub on each writer's first write, which adds a graph edge to every exported configuration.
- `actor: ActorId` (`:1061`), `awaiting_actor: Option<CallId>` (`:1095`), `retire_actor: bool` (`:1098`),
  `actor_assigned(call, actor)` (`inputs.rs:125`), the hydration `Automerge::new().with_actor(self.actor.clone())`
  (`inputs.rs:383`), the retire rule (`inputs.rs:480`, "a read gave the live document a change of its own actor it does not
  apply"), `pump.rs:42,148,155,249-254`:
  - `actors: BTreeMap<IndividualId, ActorId>` filled lazily from `actor_of`.
  - `awaiting_actor` becomes `Option<(CallId, IndividualId)>`: still **one** in flight document-wide, because the wait
    blocks hydration, which is document-wide (the Quint `aw` flag stays a bool).
  - `retire_actor` becomes `BTreeSet<IndividualId>`: the retire rule at `inputs.rs:480` now compares an incoming change's
    actor against *every* writer's actor (a change of `B`'s actor the document does not apply makes the machine retire
    `B`'s actor before `B` next writes, not `A`'s).
  - Before each local write (`Writes::Encrypting` setup in `inputs.rs`, `Document::write` `:58`, `ingest` `:82`, `prepare*`
    `:307-325`) the machine sets the live automerge actor to the writer's (`Automerge::set_actor`), so one live document
    serves k writers. **The hydrated document holds every writer's own last change** (it reads the whole tree), so law 12's
    proviso ("provided it holds it") is per `(document, individual)` and needs no new mechanism.
- `Edit<O>` (`document/edit.rs:34`) / `Work<O>` (`document.rs:921`) / `Queued::{Write,Plan}` (`:~969`) / `Built` (`:~944`):
  **Proposed** a `writer: IndividualId` on `Queued::Write`/`Plan` and `Built`, not on `Edit`, so `DocEdit` (the caller-facing
  builder, `facade.rs` re-export of `document::Edit`) stays closure-and-options only and `by` is a parameter of the call
  (**Q2**: the design says "`DocEdit` take `by`"; `edit(by, DocEdit)` and `DocEdit::by(..)` are both faithful).
- Inputs (`inputs.rs:58,82,307,315,325`): `write(ticket, handle, by, edit)`, `ingest(ticket, by, changes)`,
  `prepare(plan, by, edit)`, `prepare_work(plan, by, work)`, `prepare_ingest(plan, by, changes)`.
- Commands (`document.rs:806-846`): `PrepareEncrypt { call, by, changes }`, `NewActor { call, by }`. `Cover { call }` carries
  no `by`: the **cipher** picks the covering individual (R4).
- Driver (`document/driver.rs`): `write` (`:316`), `ingest` (`:361`), `Input::ActorAssigned` (`:186,941`), `cover` (`:693`,
  `cipher.checkpoint(doc, heads)` now answers `(by, Plain)` and `cover` signs the checkpoint commit as `by`, so `Write` needs
  `by`: `Write.by`, `translate.rs:~175`), `run_call` PrepareEncrypt arm (`:~620`).
- Hub `submit` (`hub/driver.rs:~700-780`): `Vec<(DocId, Work<O>)>` becomes `Vec<Entry { doc, by, work }>`; `delegate`
  (`:~735`) passes `by` to `document.write/ingest`; the coordinator's `submit` (`coordinator.rs:477`), `DocChanges`
  (`:321`), `Command::CommitUnsealed` (`:349,835`, `coordinator/driver.rs:197,294-314`) and `Unsealed::of(doc, by, ..)`
  (`translate.rs:537-560`).
- Hub law 12 (`hub.rs:171-205`, state `derived: BTreeMap<DocId, ActorId>` `:770`, `derive_actor` `:1217`, `Report::NeedsActor`
  `:473` -> `{call, by}`, `:934`, `start` `:1252`, `Config::actor_base`/`ActorBase(Fn(DocId)->ActorId)` `:323-342,359`):
  - `derived: BTreeMap<(DocId, IndividualId), ActorId>`; `ActorBase = Fn(DocId, IndividualId) -> ActorId` (the facade's
    `ActorBase(Fn(IndividualId, DocumentId))` `facade.rs:362` and its adapter `hub_config` `facade.rs:1121-1136`, which today
    resolves a view through `directory.view_of(doc)`, is simplified: the Hub's closure takes the individual and resolves
    only `keyhive_of(doc)`).
  - `base_actor(nonce, doc)` fallback (`hub.rs:359-373`, "unique to this process") hashes `(nonce, doc, individual)`.
  - The derivation keeps `ACTOR_TAG` replacement (`:330`); the "no two machines at once share an actor (law 1)" bullet is
    **restated**: one machine per document, one actor per `(document, individual)`, so no two live writers share an actor
    because the map is keyed by writer. State the mechanism in the law's text, not a pointer.
  - Planted bug `Plant::SameActor` (`:757`) stays.
- Writing as an individual **without a CGKA leaf yet** is the checkpoint rule's business (`implied_cgka_adds`), unchanged.

### 2.4 Hub/driver internals that name views (all in the flip commit)

- `Hub` per-doc state is already per `DocId`; with `DocId` = document nothing changes in `docs: BTreeMap<DocId, Doc>`.
- `hub.rs:73-80,288-301` docs of `Subject::Doc` ("a view of a document the hive holds") and `Subject::Absent` ("see
  `Catalog::views_of`") are rewritten.
- `Subject::Doc(DocId)` is **ambiguous across individuals** once there is one `DocId` per document: `Interest` keys leases by
  `Subject`, and `Hub::standing(subject, eligible)` is a full replacement per subject (`net.rs:1366-1380` builds it per
  node), so two individuals' nodes would overwrite each other's eligible sessions for one `DocId`. P3 (`Subject::Doc{by, doc}`)
  prevents this; `Hub::interest_acquired` (`hub.rs:887-899`) still demands the document and counts the lease per
  `doc`, summed across owners. See R1.

## 3. Stage 3: facade

### 3.1 Handle (`facade.rs:1946-2336`)

- `BigHive::get_doc(by, &doc, options)` (`:1727`) becomes `get_doc(&doc, options)`. Interest is the only reason a `by`
  survives on opening: **Proposed** `OpenOptions::interested(by)` carries the owner (`OpenOptions` is in `facade.rs`;
  `interest: bool` at `OpenOptions` becomes `Option<IndividualId>`), so `get_doc` stays individual-free. Doc `:1713-1726`
  ("Two handles on one document through two individuals are two views") deleted.
- `BigDocHandle` (`:1946`): remove `individual` (`:1950`) and `individual()` (`:1991`); `bind` (`:2299`) calls
  `directory.lookup(doc)` (no registration step: `BigHive::view_of` `:2325-2336` and its "registered if held through another
  individual" branch are deleted); `Bound` (`:1960`) unchanged.
- Reads: `read`, `try_read`, `read_at`, `try_read_at`, `export`, `subscribe` take no individual (they do not today either;
  they used `self.individual` implicitly). The Document answers `Rejected::Unreadable` (`document.rs:720`) when the machine's
  `readable` is false, which `read_answered` (`:2096-2121`) already maps to `ReadError::Unreadable`: fail-closed. Update the
  variant's doc (`:745-748`, "The individual may not read the document" becomes "no local individual stands over it").
  The observer records (`:2012,2115,2179,2223`) `(self.individual, ..)` lose it (`observer` consumers: `e2e` observers that
  match the tuple; grep `handle.read|handle.edit` finds none outside `facade.rs`).
- Writes: `edit(by, DocEdit<R,E>)` (`:2154`) and `ingest(by, changes)` (`:2210`) submit `Entry{doc, by, work}`.
- `availability()` (`:2255`) and `ready()` (`:2265`) take the individual implicitly via `Subject::Document`'s
  `BigHive::availability(by, ..)` (`facade/interest.rs:305`): the document case ignores `by` (document-level readiness);
  group and part subjects still need it. **Proposed**: the handle's `availability()` becomes the Hub's document availability
  with no `by`; `BigHive::availability(by, &Subject)` keeps `by` for Group/GroupPart.
- `doc_head_state` (`:1760`) and `tree_of` (`net.rs:1711-1718`, test) use `any_view`: both become `lookup`.
- `create_doc(by, ..)` (`:1624`) keeps `by` (a founding is an act): `directory.reserve(id, acting(by))` (`:1657`) becomes
  `reserve(id)`; `directory.settle/release` unchanged. `Founding` plan path `plan.rs:606` likewise.
- `known_as`'s `directory.holds(doc)` (`:1467`) becomes `lookup(doc).is_some()` (reserved ids excluded, as `holds` did).

### 3.2 Interest (`facade/interest.rs`)

- `hub_subject(by, Subject::Document(doc))` (`:315-335`): `lookup(doc, by)`/`register(doc, by)`/`Absent` becomes
  `lookup(doc)` -> `hub::Subject::Doc{by, doc}`, else `Absent{by, doc}`. The "registered if held only through another
  individual" branch (`:320-322`) is deleted. Module docs `:53-60` ("a view of it that has applied what is stored") restated.
- `Interest` machinery (`:120-170` `Key`, `of(by)`) already keys by `(Subject, hub::Subject)` per owner: no structural
  change, `hub::Subject::Doc` just gains `by` (P3).

### 3.3 Plans (`facade/plan.rs`)

- `Plan::edit(&handle, edit)` (`:231`) and `ingest` (`:244`) become `edit(&handle, by, edit)`, `ingest(&handle, by, changes)`.
  `writers: Vec<IndividualId>` (`:158`) is now the caller's `by` per entry, not `handle.individual` (`:348`).
  `Target::{Bound, Unbound(DocumentId, IndividualId)}` (`:357-364`) loses the individual: `Unbound(DocumentId)`.
  `push` assertion "a plan names a document once, whichever individual's view it is" (`:343-346`) becomes "a plan names a
  document once" (still true: one machine per document, one preparation per document per plan).
- **Relax two asserts, as the design says**: `plan.rs:586-589` "a plan's foundings run as one individual" and
  `:683-698` "the entries of a plan whose run encrypts them are views of the individual that runs it". The first becomes
  "each founding names its founder" for the *document* founding signers (but a batch that founds several documents is
  one keyhive run as `batch.by`, `Founding::check` `:417-446`, still asserts `by == batch.by` for foundings of the same
  batch: that rule is about the **membership signer**, which the design keeps single, and is not relaxed). The second is
  replaced by: entries name their writers freely; the run encrypts every entry in the **runner's** keyhive instance
  (`keyhive_driver.rs:984-1000`, `Attached.unsealed`), and the commit is signed/actored as the entry's `by`
  (`Unsealed.by`, `translate.rs:537`). **Q3** is whether the runner's CGKA leaf may encrypt content "written" by a sibling
  and whether the keyhive-level `Denied` check (`LockedError::Denied`) is judged for the runner or the writer.
- `Plan::memberships` doc `:308-322` ("The plan's entries are `by`'s views") rewritten.
- `write_docs` (`:677-780`): `Target::Unbound` resolution (`:704-709`, `view_of`) becomes `lookup(document)` ->
  `PlanError::Absent`.
- Module docs `plan.rs:14-20,47,92` ("Acting individuals", "views") rewritten.

### 3.4 Checkpoint and cover

- Today `Command::Cover` (`document.rs:854`) -> `cover` (`document/driver.rs:693`) -> `cipher.checkpoint(doc, heads)`
  (`cipher.rs:337`), implemented in `keyhive_driver/hive/ops.rs:~760-781` against the view's individual and its CGKA leaf
  (`implied_cgka_adds`). With one machine per document it runs once. **Proposed**: the cipher chooses the individual
  (the most senior registered individual with standing and a leaf; the design says "as some authorized individual with a
  leaf (the most senior)"), and answers `(IndividualId, Plain)`; `cover` then writes the commit through the same
  `Write` path as `by`. "Most senior" is not defined in this crate (Q4).

### 3.5 Facade pieces that follow a handle's individual into the node

- `facade/net.rs:1366-1380` `standing(hub, docs)` filters docs to the node's views (`view_of(doc).individual == me`);
  `:1578` calls it with `views_of_individual(peers.me)` at connect. **Both become a Keyline query** (the documents `me`
  stands over at `serves` level, the design's "per-individual which of my individuals hold it becomes a Keyline query at
  use time", and the same floor `standing` already applies to *peers*). See R3 (this is the largest non-obvious behaviour change).
- `net.rs:907-912,960-975,1397`: `Subject::Doc(doc)` matches gain `{ by, doc }`; `Connections::route` (`:894`) and
  `Content::object_of(doc)` (`facade/content.rs:447`) read `names(doc).tree`: unchanged.
- `net.rs:1997-2075` (`NodeEphemeral::document_topic`, `publish`, `NodeSubscription::recv`): `directory.lookup(keyhive, me)`
  as "this individual holds a view, else NoKey" (`:1997,2017,2073`) becomes `lookup(keyhive)`; the key is `Handle::epoch_key(doc)`
  (`keyhive_driver.rs:704,1265`) which reads `keys.current((who, keyhive_doc))` for the **individual the view named**
  (`:2119-2135`). The signature becomes `epoch_key(doc, by)` for the node's `me`, and "an individual with no standing holds
  no key" is now a standing check, not a registry miss. Q5.
- `facade/content.rs:257-290` `Naming::register(names)` registers `(keyhive, individual)` and names the doc to the keyhive
  driver with `who`: becomes `register(keyhive)` and `name_doc(doc, keyhive)` (the `named` memo `:36x` keyed by `DocId` is now
  right per document, not per view).
- `facade/sync.rs:148-178` `sync_doc_with_peer(by, doc, peer)` keeps `by` (the session is the individual's). `names_of(doc, by)`
  (`:158`) becomes `names_of(doc)`; `directory.lookup(doc, by)` (`:173`) becomes `lookup(doc)`; the receipt waits on the
  document's own `hub.settled(id)`.
- `big_hive_iroh/lib.rs:317,407,546` use `ServingNode::individual()` (serving stays per individual): **unchanged**.

## 4. Stage 4: the machinery that goes

Deleted in the flip commit (forced by compilation): `Directory::views_of`, `DocDirectory::{of, views_of_individual,
any_view, view_of}`, `BigHive::view_of`, `Target::Unbound`'s individual, the per-view feed fan-out (`hub/driver.rs:1110`),
the `Subject::Absent` per-view search (`:1476-1494`), `DocNames.individual`, `Names.who(doc)`.

Residual cleanup commit C:

- `keyhive_driver.rs:2398-2470` `committed()`: `Touch::Run` evicts `lane(by).machine.evict(view)` for each moved view of
  another individual and then sends `Notice::EpochMoved { docs: moved }` once per view. **The eviction stays** (instance
  memory, 7(a)): it becomes "evict `doc` from every lane that has it loaded". The notice becomes one `DocId` per document
  (no `others` list; the `Touch::Rotated(doc)` arm `:2429-2447` computes `others` from `viewers_of`, deleted, and sends one
  `EpochMoved { docs: [doc] }` **only if** a sibling lane held the doc loaded).
- `Names` (`keyhive_driver.rs:1384-1470`): `by_id: DocId -> (DocumentId, IndividualId)` becomes `DocId -> DocumentId`;
  `viewers` and `viewers_agree()` (`:1390,1413`, asserted `:2399`) become "which lanes hold it loaded", kept inside each
  lane (`Siblings`, `siblings.rs`, which tracks "the documents it has a view of" in its docs, `:12-17`, becomes "documents its
  lane has loaded"). `name()` (`:2040-2070`) loses `who` and the two asserts "a view keeps its keyhive document and its
  individual" / "an individual has one view of a keyhive document" (the latter is vacuous now). `Handle::name_doc(doc,
  keyhive_doc, who)` (`:846`) loses `who`. This overlaps stage 1; **assign it to lane K** (section 6).
- `e2e/multi_individual.rs:634-687` waits become immediate reads (`until("B's view reads A's write")` `:654`, `until("A's
  view reads B's write")` `:669`).
- Doc updates: `facade.rs:43-50`, `directory.rs:1-45`, `translate.rs`, `hub.rs` (law 12 text, "Readable" `:~250`), ADR 066 section 3
  (`docs/adrs/2026-11-28-open-versus-serve-and-identity-above-nodes.md`), `docs/scratch/big-hive-multi-identity.md` section 3, `docs/scratch/local-sibling-sync.md`,
  `document/spec/README.md`, the two `.qnt`-adjacent READMEs.

## 5. Cross-crate consumers

| Crate | Sites | Change |
|---|---|---|
| `big_hive_iroh` | `e2e.rs:286,290,306,725` (`get_doc(self.core.who, &doc, OpenOptions::default())`, `.edit(DocEdit::plain..)`); `lib.rs:317,407,546` (`serving.individual()`) | `get_doc(&doc, ..)`, `edit(who, ..)`. `lib.rs` unchanged. Update `public-api.txt` (`cargo x guardrails api --all --check`) |
| `big_hive_web` | `worker.rs:267,274,508,519,530` (`get_doc(me, &doc, OpenOptions::default())`, `handle.edit`, `held.edit`); `:363` (`net.node.individual()`) unchanged | same |
| `big_cabinet`, `big_node`, `big_blobs`, `day_cli`, `daybook_*` | none at this base (`big_repo`); on the port branch these call `get_doc(by, ..)`, `write_docs`, `Plan::edit` | the cabinet lane adapts: "mandatory drawer -> individual" becomes the `by` of `edit/ingest/Plan::edit`; reads drop the individual; `individuals_with_access` (`facade.rs:1426`) is **unchanged** (it is how the cabinet picks its senior individual) |
| guardrails | `big_hive/guardrails.toml` `[migrations]` hash for `003_hive_document.sql`; symbol/module budgets; `big_hive_iroh/public-api.txt` | `cargo x guardrails bless`, `lint`, `api --all --check`, `doctor`, `check-matrix` (the crate builds for `wasm32-unknown-unknown`; no new native-only deps) |

## 6. Tests

### 6.1 Must change (named)

Document machine / sims / spec (P1+P2):
- `document/tests/conformance.rs` (rig: `author_change`, `fresh_actor` `:620`, the `actor` event `:597-598`, `actor_call`
  `:213`, `next_actor` `:221`, `Start { actor }` `:263`): events and commands gain the writer; rebuilt on the regenerated graphs.
- `document/tests/laws.rs` (23 actor hits), `oracle.rs` (7), `invariants.rs`, `document/sim.rs` (13), `sim/cases.rs`: per-writer
  actors; the law-12 oracle becomes per `(document, individual)`.
- `hub/tests.rs`: `law_12_a_machine_starts_under_the_embedders_base_actor_every_time` (`:965`),
  `law_12_an_undecided_commit_derives_a_new_actor_that_keeps_the_claim_and_later_machines_keep_it` (`:984`),
  `law_12_without_a_base_every_document_has_an_actor_of_this_process` (`:1036`); `hub/sim.rs` (35 actor hits), `hub/sim/{cases,ops}.rs`.
- `e2e.rs` (`FakeCipher` `:713`: contract line 3 "every predecessor's key is held" is now "held by an authorized sibling";
  `TestDirectory` `:205`), `e2e/write_equiv.rs:282` (`Gated`), `e2e/real.rs:242` (`Watched`), `e2e/hub_driver.rs:54`
  (`TestCatalog`), `sync/tests.rs:176-213` (`Docs`), `executor/suite.rs:228` (`doc.individual = self.who`).

Flip (F, T):
- `e2e/multi_individual.rs`: `two_individuals_of_one_hive_have_a_view_each_of_a_shared_document` (`:634`; rename
  "two individuals write one document", immediate reads, two actors from two writers via `through.edit(a, ..)`/`edit(b, ..)`),
  `an_individual_without_standing_does_not_read_the_document` (`:690`; becomes: a write `by` C is refused; a read passes
  because A stands; after revoking A and B (every local individual) a read is `Unreadable`),
  `an_interest_in_an_absent_document_is_met_by_its_arrival_through_a_sibling` (`:847`; `Subject::Absent` no longer searches a view),
  `the_hive_lists_its_individuals_and_which_of_them_hold_standing_over_documents` (`:588`, unchanged semantics).
- `e2e/two_hives.rs`: `law_1_the_individuals_of_one_hive_share_no_key_endpoint_or_actor` (`:578`: the **isolation law is
  restated**: keys, endpoints and actors stay disjoint per individual; "no view" is no longer a clause), `law_9_a_burst_of_concurrent_writes_from_two_individuals_uses_distinct_actors` (`:629`; the
  wait `until("every write reaches every view")` `:651` becomes an immediate read), `Site::actors` (`:210`), `Site::read` (`:179`, "Err if its view is refused").
- `e2e/test2/multi_write.rs`: `a_plan_may_carry_entries_of_two_individuals` (`:138`), `an_entry_of_an_individual_that_may_not_write_refuses_the_whole_plan` (`:115`),
  `a_document_named_twice_in_a_plan_is_a_programming_error` (`:225`, message), `a_plan_founds_a_document_with_content_and_parents_beside_an_edit` (`:250`),
  `a_plan_whose_edit_fails_does_not_found_its_document` (`:299`).
- `e2e/test2/plan_memberships.rs`, `plan_multi_found.rs` (`:196` "once its membership has reached its own view"), `plan_atomic.rs`,
  `plan_census.rs`, `facade_errors.rs`, `access_matrix.rs`, `revocation.rs`, `roster_census.rs`, `capability.rs`, `stress.rs`
  (+ `stress/model.rs`: "Per-view convergence" `:61-64` becomes per-document; the node-level model of what each individual reads is unchanged, since reads are authorized per standing),
  `topologies.rs`, `notifications.rs`, `encryption.rs`, `conn_lifecycle.rs`, `edit_preconditions.rs`, `founding.rs`, `e2e/{content,hub_keyhive,ephemeral,costs,nodes,rounds/sync_api,laws/heads_scope,two_hives/*}.rs`, `e2e/nodes/sim/crash.rs`:
  mechanical `get_doc(who, &doc, ..)` -> `get_doc(&doc, ..)` and `handle.edit(..)` -> `handle.edit(who, ..)`. Most go through `Acting`
  (`e2e/nodes.rs:137-217`, `Acting::get_doc` `:210`), so the fixture absorbs ~half; ~100 direct `.edit(`/~97 `get_doc(` sites remain.
  `hub_keyhive.rs:654` `a_document_is_written_under_its_embedders_actor_across_evictions_and_at_heads` stays and adds the writer.
- `keyhive_driver/tests/individuals.rs`: delete `a_second_view_of_one_keyhive_document_by_one_individual_is_refused` (`:731`:
  the invariant it pins no longer exists); the two tests that prepare on `DOC` and `DOC + 1` as two views (`:217,624`) prepare
  on one `DOC` with `by` A and B; `world.rs`, `locked.rs`, `keys.rs` name docs with an individual (`name_doc(.., who)`).
- `e2e/costs.rs` (`put(site, i, doc, key)` `:615`): signature only; the census *numbers* are stage 5.

### 6.2 New tests (what each pins)

1. `document/sim` + Quint `graphWriters`: two writers share one machine; a failed commit by A asks only A's actor; B's next write
   keeps its actor and A's next write reads the derived one. Pins law 12 per `(document, individual)`.
2. Conformance mutant: a machine that reuses A's actor after an undecided commit by A while B wrote between fails the law. Pins the planted bug `Plant::SameActor` per writer.
3. `hub/tests.rs` `law_12_actors_are_per_writer`: base per `(doc, individual)`; derivation for A leaves B's base intact; a restarted machine keeps A's derived and B's base.
4. `e2e` `a_write_by_one_individual_is_read_at_once_by_every_other_individual`: no wait; the regression the design names (nodules' drawer
   tests read the descriptor right after the steward rewrote it). Replaces both `until(..)` calls in `multi_individual.rs`.
5. `e2e` `a_read_is_refused_only_when_no_local_individual_stands`: revoke A (still reads via B), revoke B (`ReadError::Unreadable`, write by C refused, no write by revoked A passes). Pins fail-closed revocation, the design's section 3.
6. `e2e` `an_individual_registered_after_its_grant_makes_the_document_readable`: grant arrives before `register_individual`; the document starts without an epoch move. Pins R2.
7. `e2e` `a_sibling_writes_on_heads_only_another_sibling_read` (stage 1's pin at facade level): B edits at heads A had read, no `NoKeyForPredecessor`.
8. `e2e` `a_plan_carries_entries_by_several_individuals_with_a_membership_batch`: entries by A and B, batch signed by A; actors differ; the commit is one transaction. Pins the relaxed assert (needs Q3).
9. `e2e` `two_individuals_interested_in_one_document_route_independently` (hub + facade): the leases and their eligible sessions are per individual; dropping one leaves the other's route. Pins R1.
10. `e2e` `a_node_serves_the_documents_its_individual_stands_over_at_connect`: connect with documents registered through a sibling; the node's `standing` includes them. Pins R3.
11. `directory` unit: `reserve` over a registered document answers `None`; one `DocId` per document across `register` races; restart reloads one row per document.
12. `executor/suite`: a commit's epoch check reads through no particular individual (`DocCommit` without `individual`; sealed rows of the writer still go to the writer's store). Pins that `if_epoch` is per document.

## 7. Where the per-view assumption is load-bearing in non-obvious ways (risks)

- **R1. `Subject::Doc` carries no owner.** One `DocId` per document means two individuals' interests in it are one subject, and
  `Hub::standing(subject, eligible)` is a full replacement per subject (`net.rs:1366-1380`, `Interest::standing`): node A's
  standing erases node B's. P3 must land first. The Hub's `interest` counter per doc (`hub.rs:890-892`) sums owners.
- **R2. Readability has a registry input.** Today readability reads Keyline for `(view's individual, doc)`. It becomes a function
  of the hive's `registered` set, so `register_individual` can flip documents (R2 above). A restart loads `registered` from the
  registry before the first feed read; verify the order in `BigHive::open` (`facade.rs:921-1145`).
- **R3. `views_of_individual(me)` is how a node learns which documents to offer peers at connect** (`net.rs:1578`), and an
  individual with no registered view was offered nothing. Replacing it with a Keyline query changes which documents a node's
  session may serve and when (a document held only because a sibling pulled it is now served by every sibling's node that
  stands over it). That is the design's intent (serving stays per individual by standing) but it is a behaviour change to pin
  (test 10) and to cost (a Keyline read per connect, not per view).
- **R4. Cover/checkpoint authorship.** `Cover` is issued once per document but must be written by an individual with a CGKA leaf and
  signed as it. With one machine, a document held by no individual with a leaf (all standing but no leaf yet) cannot checkpoint:
  `implied_cgka_adds` must still issue the add on the next write, and the machine must not loop on `Cover` (its owed-audit
  trigger `document.rs:~1105`). Today each view covers under its own leaf.
- **R5. Eviction of a sibling instance must remain** (section 4). Deleting it with the "cross-view machinery" would leave
  an instance holding a stale document and make `NotLoaded` and stale-epoch failures (`keyhive_driver.rs:2056-2062` comment).
- **R6. Frontier/heads rows**: `names.frontier`/`object` are shared already, so the executor's `FrontierWrite` (`translate.rs:318-324`,
  `if_prior_rev`) loses its k-writer contention; any test asserting a stale-prior retry between views must be deleted, not kept.
- **R7. `executor::check_epochs`** (`executor.rs:932`) reads `doc_epoch` through `(self.stores)(doc.individual)`: the epoch table is the
  replica's (`backend.rs:685-686` says so), so any store answers. Use the commit's first writer; do not invent a fake individual.
- **R8. Keyhive rows routing** (`translate.rs:300,308`: sealed rows keyed by `names.individual`, `executor.rs:320-323,793-794`):
  becomes keyed by the **writer** of the write (`Write.by`). A `Write` that is frontier-only (`changes: None`) still pushes `content_heads`
  under an individual (`:308-310`): use the writer that produced the frontier (the machine's last writer, or the covering individual).
- **R9. Ephemeral keys** (`net.rs:1997-2075`, Q5): publishing and opening on a document topic need an individual's key, and a node
  serves as one individual. Fail closed with `NoKey` when that individual does not stand.
- **R10. Heap census tests** (`e2e/costs.rs`): they construct per-individual documents; signatures change, numbers move (stage 5).
  `an_idle_individual_costs_bounded_heap_registered_and_open` (`:397`) is unaffected.
- **R11. Group parts / access feed**: `access_feed.rs` is hive-wide by construction (module docs "The part is hive-wide, not per individual"),
  `group_parts` and `declared` serving are by principal; none reads `hive_document` or a view. `Catalog::heads` (`catalog.rs:~196`) reads the document's object parts by `names(doc).object`: unchanged.
  The access feed is **not** what feeds `readable` today (Keyline powers are); the design's "fed by the access feed for every registered individual" is realized as the `members_of` snapshot (R2), not by consuming the feed (Q6).

## 8. Lanes

- **Serial spine**: S1 (keyhive lookup; lane K) -> P1+P2+P3 (lane P) -> F (lane F) -> C.
- **Lane K (keyhive driver; the stage-1 lane extends)**: `keyhive_driver.rs` (`Names`, `Input::{PrepareEncrypt,Decrypt,EpochKey}`
  to carry `by` or pick a lane, `name_doc`), `keyhive_driver/hive*.rs` (`write_name`, `checkpoint`, `commit_plan` per-entry writer),
  `keyhive_driver/siblings.rs`, `keyhive_driver/tests/*`, the `Cipher for Handle` impl (`:1311`). Owns every edit to `keyhive_driver*`
  so F does not collide. Receives the `Cipher` signatures from lane P in P1 (a one-file trait change, `cipher.rs`).
- **Lane P (Document + Hub, spec)**: `document.rs`, `document/*`, `document/spec/*` (`.qnt`, `.py`, `*.graph.json`, README),
  `hub.rs`, `hub/*`, `coordinator*`, `cipher.rs`, `e2e.rs` fakes (`FakeCipher`, `TestDirectory`), `e2e/write_equiv.rs`, `e2e/real.rs`,
  `hub/tests.rs`. Disjoint from `facade/*` by files. Runs **in parallel with lane K** after the Cipher trait is agreed, and
  **before F**.
- **Lane F (flip)**: `facade.rs`, `facade/*`, `translate.rs`, `executor.rs`, `sqlite/*`, `hub/catalog.rs`, `hub/driver.rs` (feed rows,
  `Absent`), `sync/*`, `e2e/nodes.rs` fixtures, `big_hive_iroh`, `big_hive_web`, `guardrails.toml`. Cannot start before P3 and S1 (the
  flip needs the `Subject::Doc{by}` and the keyhive lane choice). One owner: the commit is atomic.
- **Lane T (tests, starts when F pushes a compiling library)**: `e2e/test2/*`, `e2e/two_hives*`, `e2e/*.rs` other than the fixtures,
  `e2e/multi_individual.rs`, `keyhive_driver/tests/*` call sites. File-disjoint from F once the library compiles (F's `cfg(test)`
  compile errors are exactly T's work list), and it also adds the new tests of 6.2 (items 4-10).
- **Serial because of shared state**: `translate.rs` `Write`/`DocNames`, `Directory`/`Catalog` traits, and the `Cipher` trait are one contract
  across all lanes; P1 lands the trait changes that do not depend on the flip (`by`), F lands the ones that do (`DocNames`, `doc_of`).

## 9. Questions the code raises that the design doc does not answer (report, not decided)

- **Q1. Where does the machine get its actor per writer?** `Start.actor_of` closure (pure, no graph change) or a Hub round
  trip on each writer's first write (extra edge in all four exported graphs). Proposed: the closure.
- **Q2. `DocEdit` and `by`.** The design says `DocEdit` takes `by`. `edit(by, DocEdit)` keeps `DocEdit` a closure-and-options
  builder reusable across writers; `DocEdit::by(IndividualId)` is more literal. Public API either way.
- **Q3. A plan with a membership batch and entries by other individuals.** The run encrypts entries in the runner's instance with the
  runner's leaf; the entry's writer only signs and gives the actor. Is that acceptable to remotes (design: "to a remote this is a
  perfectly connected peer"), and is the keyhive `Denied` check judged for the runner or the writer? The facade's
  `Catalog::writable` already judges the writer, but `LockedError::Denied` is the runner's. The cabinet case (design 7(b)) needs
  only same-signer batches.
- **Q4. "Most senior individual"** (checkpoint/cover and the cabinet's interest) has no definition in `big_hive`. Candidates:
  highest `Power` over the document, ties by `IndividualId` order (what `individuals_with_access` returns, `facade.rs:1426`), or the
  cabinet's choice passed in. Who defines it for the cover, which no caller invokes?
- **Q5. Ephemeral topic keys per individual.** The key is an individual's epoch key; with a shared CGKA tree and per-individual
  instances, can `NodeEphemeral` of individual I seal for the document while I has standing but no key (a sibling holds it)? Under
  7(a) the lookup is internal, so `epoch_key(doc, by)` could consult siblings. Fail-closed `NoKey` is the safe default.
- **Q6. Is `readable` supposed to be fed by the access feed or by the Keyline snapshot?** The doc says the former; the Hub reads
  Keyline directly today (`catalog.rs`) and the feed is a *separate* local log for consumers. This plan keeps Keyline (one
  `members_of` snapshot, same moment as the keyhive commit) and does not couple the Hub to the feed's cursor.
- **Q7. Two registered individuals, one a reader and one revoked, and a write by the reader**: the design says a write passes the
  access check as `by`; under per-document readability the machine is readable (the other individual reads) but a write by a
  reader (not editor) is refused by `Catalog::writable`. Confirm that is the intended `DocEdit` error (`PlanError::Denied`), not a
  silent fall through to a sibling who may edit.
- **Q8. Quint model size.** Adding the writer to queue items multiplies state in `graphWrite`/`graphMixed` (the largest exported
  graphs are `cancel` at 19k lines). Proposed: existing configurations stay single-writer (W=1), and one small new configuration
  has W=2 and only the actor flow; confirm that satisfies "the Quint document model ... updated accordingly".
- **Q9. Directory registration on arrival.** Today the first tree a peer sends registers "a view of the individual the node serves
  as" (`NodeDocs::register`). With one row per document the registering node's individual is irrelevant, but
  `Documents::by_object` still answers names for a document no registered individual stands over yet (a pull by an
  individual before its grant). Confirm the Unreadable machine for such a document is intended (it is what a view with no standing is today).

## Answers to Q1–Q9 (automata, 2026-12-03, from the operator's settled design)

- **Q1 (actor per writer):** the base actor stays the embedder's pure `ActorBase(individual, doc)`. The derived-actor mechanism of law 12 (the `NewActor` round trip after an undecided commit) stays as it is, keyed by (document, individual), and is taken only when that writer needs a derivation. No extra edge on the ordinary path.
- **Q2:** `edit(by, DocEdit)`: an explicit parameter. The operator prefers explicit to builder state.
- **Q3:** in a plan with a membership batch and entries by other individuals, the runner `by` signs and is judged for the membership steps; each entry is encrypted, signed and judged (`Denied`) for its own writer. Sealing uses the document's current epoch secret, which every authorized sibling shares; an update operation a write issues is signed by that write's writer.
- **Q4 ("most senior"):** callers that act outbound name the individual (Interest `as_`, writes `by`); the hive never picks for them. The one internal choice is checkpoint/cover authorship: the hive picks, deterministically, the registered individual with a CGKA leaf that has the highest standing over the document, ties broken by the lowest individual id. Flagged to the operator as the one observable internal choice.
- **Q5:** `epoch_key(doc, by)` consults authorized siblings (perfect connection); the ephemeral message is still sent and signed as `by`.
- **Q6:** `readable` is fed by one Keyline `members_of` snapshot over the registered individuals (the source of truth the Hub already reads), recomputed on every access move and on `register_individual` (the re-read the risk list names).
- **Q7:** confirmed. A write by an individual below Edit is `Denied`; there is no fall-through to a sibling, since the writer is explicit.
- **Q8:** agreed. Existing Quint configurations stay at one writer; add one small two-writer configuration.
- **Q9:** a tree that arrives before any grant is stored and unreadable (no local individual stands), and becomes readable when a grant lands (re-read on the access move), as today.
