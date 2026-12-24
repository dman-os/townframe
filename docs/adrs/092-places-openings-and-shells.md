# ADR 092: Address content and tools; arrange panels with Cabinet data

**Status:** Proposed, revised 2026-12-24 after operator review. Implementation scope is recorded under Consequences; remaining routing and multi-device behavior is a design, not a delivery report. The Lexicon names are experimental.

**Related:** [Shell grammar](../fdrs/006-shell-grammar.md), [shell micro](032-shell-micro-and-component-kit.md), [navigation rack](058-the-navigation-rack.md), [browsing and composing](../fdrs/010-browsing-and-composing-in-daytxt.md), [queries](090-portable-queries-and-coverage.md), [presentations](091-content-driven-composition.md), [Intxt's context design](../scratch/intxt-context-and-composition.md).

## Context

A reader wants to put “intxts”, a particular review, a personal Garden list and Theme Lab beside each other. On another device without Intxt, the arrangement must still be intelligible. Reinstalling Intxt must not rearrange it. Conversely, an Intxt review frame might own a whole window without owning the addresses of the things it shows.

The old [tables model](../../src/daybook_core/tables.rs) gave tables, windows, tabs and panels separate identities but no portable subject on a panel. FDR 006 separated structure from meaning. Keep that separation:

- A **panel** is still the unit guests supply. [Shell panels](../../src/micro_shell_manifest/lib.rs) declare compatible sockets: `Sidebar`, `List` (main content, not necessarily a list), `Details`, `Sheet`. A panel may fit several. `home` is a flag, not a class. There is no tool or document socket. A frame may itself host panels.
- Today [Theme Lab](../../src/micro_theme_lab_manifest/lib.rs) contributes a list panel. [Intxt](../../src/micro_intxt_manifest/lib.rs) contributes to **Layout**, whose [panel contract](../../src/micro_layout_manifest/lib.rs) is different. Neither currently declares a portable launch contract. A Clay **view endpoint** is mountable code, not a saved **view definition**.
- [Registration](../../src/clay_collection/registration/durable.rs) can survive restart, but installation scopes are replaced locally. A projected winner for a text key is not proof there was only one claimant. [Daytxt configuration bindings](../../src/daytxt_core/lib.rs) use `mock_documents()`, not synchronized Cabinet documents. Neither is the owner's navigation file.

## Considered options

1. **Promote every list panel to a route.** Cheap and close to the current sidebar. Loses user entries on withdrawal, conflates chrome with identity and needs registration even for a document. Rejected.
2. **One new document per destination.** Independent sharing, but manufacturing wrappers for every drawer, datum and tool duplicates their identities. A single global JSON settings tree has the opposite problem: no independent sharing or ownership. Rejected both.
3. **Locations as values; authored definitions and arrangements as addressable datums.** Put related datums in one document when they share an audience and edit boundary. Cross documents by explicit reference. Costs a resolver and a profile bootstrap. Proposed below.

## Decision

### 1. Name what is visited, independently of how it is drawn

A **location** is a value. A **view** is authored data about what to show. A **tool** is a contract for starting an experience *without supplying a subject*. A **navigation entry** gives one location a label and an identity in an arrangement. A **table** is an arrangement for a kind of work. A **tab** is one local browsing context; a **visit** is one step of its history. Moving a tab between windows need not make a visit. A desktop shortcut starts a visit; it is not a running tab. A widget can be another host for the same view with its own state.

The useful test is **can I replace the implementation and still say what I was looking at?** “Intxts in this drawer” is a view, even when only Intxt understands its selection. A specific review is content. A forge browser launched with no repository, a camera or Theme Lab can be tools. A saved forge query is a view again. Do not encode a target as a tool name just because a guest draws it. Only an admitted implementation can *supply* a tool; anyone can *refer* to one. Neither installing a micro nor making a view requires inventing a new panel class.

### 2. Wire identities and routes

The following open union is embedded in entries and optionally in a table's `home`. Prefix each member's `$type` with `org.example.daytxt.`. `D` is `{drawer, descriptor}` (group key and descriptor document ID, checked together). `P` is Cabinet's [`DatumPin`](../../src/big_cabinet_core/reference.rs): `{ref: "dtxt:datum:…", heads?: […]}`. Absence of heads follows current; never replace a missing pin with current. `through` is optional except on drawer locations.

| Member | Fields | Canonical fragment |
| --- | --- | --- |
| `drawerLocation` | `through: D` | `#/drawer/<drawer>/<descriptor>` |
| `documentLocation` | `document: DocId, through?: D` | `#/doc/<id>` |
| `datumLocation` | `subject: P, through?: D` | `#/datum/<encoded-reference>` |
| `viewLocation` | `definition: P, through?: D` | `#/view/<encoded-reference>` |
| `toolLocation` | `contract: NSID` | `#/tool/<contract>` |

For doc, datum and view only, append `/via/<drawer>/<descriptor>` when explicitly in context. Direct opening imports no drawer preference. Copying a contextual link discloses the drawer. Encode the canonical Cabinet text reference (including any heads and position) as **one** segment: ASCII unreserved bytes literal, all others uppercase `%HH`. Split before decoding, parse once, re-encode to verify canonical form. A view names the whole `org.example.daytxt.view` datum, not a position in it. No `self` outside its document. Carry unknown fields and members; refuse to emit a lossy address. These are static-site fragments, not a change to [ADR 035](035-references-and-urls.md). Invitations, credentials, query bodies, drafts and Clay row tokens are never routes.

For example, `#/tool/org.example.dayframe.themelab.editor.v1` asks for a behavior, not a package. A user's view address is derived from its document and immutable key slot. Allocate a UUIDv7 slot once for a new definition in a shared namespace; a new dedicated document can use `main`. Rename by editing `title`. Never reuse a retired slot for a different subject. A copy has a new address; pinning in navigation does not copy. Optional human aliases would be profile-local, never canonical.

### 3. Program the view, not the renderer

Illustrations abbreviate base-encoded IDs. In a personal document V, alongside ADR 091's presentations and query, store `org.example.daytxt.view/main`:

```json
{
  "$type": "org.example.daytxt.view",
  "version": 1,
  "title": "garden",
  "presentation": {"ref": "dtxt:datum:self/org.example.daytxt.presentation/tiles"},
  "alternatives": [{"ref": "dtxt:datum:self/org.example.daytxt.presentation/list"}],
  "context": {"drawer": "zGarden", "descriptor": "zGardenDescriptor"}
}
```

`through` on the location selects the path to **V**. `context` on the view requests a particular **source** for its presentation. Storing V in personal drawer P cannot authorize Garden. Confirm a source binding separately, check it against any fixed query, and refuse mismatch. A relative query needs a binding from the current use; never silently substitute the storage drawer. `self` in each record resolves against that record's own document. Follow ADR 091 §3 for read consistency, late answers and revocation. Save a variation by writing the view, selected presentation and copied query together, remapping internal links; preserve external pins or refuse an unsafe copy. A separate profile edit can fail after this succeeds: retry the entry, not the copy.

The presentation pin can instead name an Intxt-defined datum. `alternatives` and `context` can both be omitted. Example **proposal for Intxt**, not a new generic query operator:

```json
{
  "$type": "org.example.intxt.changeList",
  "version": 1,
  "contract": "org.example.intxt.changes.v1",
  "selection": {"ref": "dtxt:datum:self/org.example.intxt.changeSelection/main"}
}
```

An Intxt selection can describe a forge, instance, repository ID, path hint and state. Check repository identity on resolution; a reused path isn't the same repository. An Intxts index in Cabinet is another possible selection. The installed implementation interprets the specialized contract, not Daytxt's note-only `Query::lower`. Never evaluate incoming network instructions with operator authority. The guest needs the appropriate method grants; Forges separately needs network consent. A host that cannot implement a required contract retains the definition and offers generic inspection, not a guessed list.

### 4. Arrange references; keep the profile independent of its targets

One small owner configuration document contains the following records. The map keys here denote datum keys, not a new enclosing record. Entry slots are abbreviated.

```json
{
  "org.example.daytxt.profile/main": {
    "$type": "org.example.daytxt.profile", "version": 1,
    "defaultTable": {"ref": "dtxt:datum:self/org.example.daytxt.table/main"},
    "tables": [{"ref": "dtxt:datum:self/org.example.daytxt.table/main"}]
  },
  "org.example.daytxt.table/main": {
    "$type": "org.example.daytxt.table", "version": 1, "title": "work",
    "navigation": {"ref": "dtxt:datum:self/org.example.daytxt.navigation/main"}
  },
  "org.example.daytxt.navigation/main": {
    "$type": "org.example.daytxt.navigation", "version": 1,
    "entries": [
      {"ref": "dtxt:datum:self/org.example.daytxt.entry/a"},
      {"ref": "dtxt:datum:self/org.example.daytxt.entry/b"}
    ]
  },
  "org.example.daytxt.entry/a": {
    "$type": "org.example.daytxt.entry", "version": 1, "label": "my garden",
    "location": {"$type": "org.example.daytxt.viewLocation", "definition": {"ref": "dtxt:datum:zViews/org.example.daytxt.view/main"}}
  },
  "org.example.daytxt.entry/b": {
    "$type": "org.example.daytxt.entry", "version": 1, "label": "theme lab",
    "location": {"$type": "org.example.daytxt.toolLocation", "contract": "org.example.dayframe.themelab.editor.v1"}
  }
}
```

Profile → table → navigation → entries are current whole `self` links of the expected kind. Traversal has fixed depth. Each entry has its own key even if two targets coincide. Order is the order of references, not alphabetic or catalog order. A label is local to the entry, so the sidebar need not read any target. Removing it must not delete the target. Version 1 edits the default table. Tables own distinct navigation sequences and each sequence owns distinct entries: sharing an entry key would let unpinning strand another table. Share the location instead. Multiple frames and concurrent offline reordering need separate proof. Unknown destination members stay visible as unsupported; missing arrangement dependencies do not mean an empty profile.

1. On explicit setup, found the profile with its initial records using `CreateDoc` in the owner's chosen writable configuration drawer. Persist the receipt's document ID and verified drawer pair in trusted local bootstrap state. On retry use the same command and payload on the same node. A command ID is **not** cross-device identity. A twin must receive or explicitly select the exact profile reference, not scan all drawers for a self-appointed profile. Missing, delayed or inaccessible configuration never triggers a second creation. No ordinary link changes the active profile.
2. Read the selected document with a handle restricted to these kinds in that drawer, `optimistic: false`. Use one frontier, require accepted records, validate the graph, then project entries. No activation, target read, or lasting credentials. An unrecognized field survives edits. Unknown required semantics block the affected operation.
3. Choose a UUIDv7 slot once when pinning. Change the entry label to rename, the navigation sequence to reorder, both records together to add or remove. Use `WriteDatums` through the named drawer with `IfDocUnchanged` at the read frontier for this small graph. On conflict retain the draft and reload for comparison; never retry blindly. A local receipt isn't a sync receipt. This detects stale local edits, not simultaneous offline moves; do not claim conflict-free ordering across twins. Revalidate after merge. An ambiguous or broken arrangement needs repair, not reset.
4. A change feed can invalidate the projection. On revocation clear protected state; retire the old generation before accepting a late result. Re-resolve software availability independently; losing a provider does not mutate the profile.

### 5. Supply panels without owning the user's arrangements

Prefer references to published factory definitions over materializing mutable defaults on every install. A package offers a labeled location as data, such as the second entry above, and separately declares a compatible view endpoint. A trusted installer can offer to copy the **entry** into an arrangement, retaining a pin to a published view where appropriate. Do not run arbitrary code to populate a sidebar. A package update may offer a new pin; do not overwrite a user's edits or resurrect a removed entry. Personal variation copies the **definition** to a writable document. A bare tool contract needs no backing content document.

This is not yet a manifest extension. [Initializer](../../src/big_cartridges_core/manifest.rs) belongs to nodules. Bundled cartridges currently [use the node publisher](../../src/clay_node/operator.rs); equal bundle names on different nodes don't imply equal publisher IDs. Theme Lab isn't on that installation path. Until there is a portable publication and retention agreement, use explicit personal entries and local resolution, not fictitious shared factory IDs.

The trusted host joins a target contract to the admitted catalog **before** winner projection. Check kind, contract version, input schema, socket and full installed identity. A tool requires an explicitly offered no-input endpoint; matching a method, title, row key or arbitrary NSID claim is insufficient. Use a trusted binding or ask the user; no provider, disabled, incompatible, ambiguous and denied are distinct. Only then redeem a lazy link. A guest viewer gets a separate authorized, typed input on its own endpoint, never an operator handle or a public `OPENED` key containing the target. Verify its live grants before disclosure and withdraw on loss. Two mounts of one incarnation are not isolation domains.

### 6. Tab history, frames and escape

One local tab has one stack of visits. Record the location and a local visit ID, not a panel instance. Adjacent previews replace; following a link pushes. Back first dismisses a temporary sheet; Forward never reopens it. Preserve selection, draft and scroll per tab locally. Resizing is not navigation. Where the host supplies history, mirror those operations into browser history, restoring both directions through the same trusted resolver. Suppress duplicate rack buttons by host capability (proposed amendment to [ADR 058](058-the-navigation-rack.md)); keep them in native/standalone frames. A fresh address recreates the target, not a private session. [The web node lock](../../src/daytxt_web/e2e/drawers.spec.ts) serializes same-origin tabs today, so two simultaneous browser tabs are **not** evidence available for free.

A future table may request a frame contract; a compatible selected root could own the whole Intxt experience. Keep navigation requests, explicit subject handoff, trusted access controls, generic data inspection and recovery available outside it. A drawer may recommend an endorsed view, not install software, replace a profile or elect itself the shell. Contextual acquisition remains deferred. Follow [ADR 032](032-shell-micro-and-component-kit.md) on device-local context versus synchronized preferences.

## Consequences

The first [implementation slice](../superpowers/plans/2026-12-24-daytxt-navigation.md) is independent of the guest UI. Both launchers use the same schema registration. [Location](../../src/daytxt_views/location.rs) handles addresses, [Arrangement](../../src/daytxt_views/navigation.rs) validates and edits the graph, and the trusted [profile adapter](../../src/daytxt_core/browser/profile.rs) creates, reads and saves it. `Session::create_profile` requires curation for drawer-owned placement. `Session::read_profile` takes an explicit `ProfileRef`; the returned draft keeps the selection and heads together. `Session::save_profile` writes only changes, returning a receipt, not a new snapshot. Read again to continue editing. The adapter does not persist the bootstrap selection.

The [shell integration](../superpowers/plans/2026-12-24-daytxt-shell-locations.md) adds **Arrange Home** to the trusted Home presentation. The [bootstrap](../../src/daytxt_core/browser/profile/bootstrap.rs) uses the existing device-local Clay `OrderedStore` (IndexedDB on web, SQLite on native), `navigation` subspace, `selection` key. It stores only the selected `ProfileRef` or, during explicit setup, the chosen drawer pair and retry command for the fixed empty version-one arrangement. Resume is explicit; reading never creates. The pointer is not a second navigation database and is not replicated. A device that already has the drawer can select a document ID there. Neither a URL nor an installed package can change that pointer.

[Themes](../../src/daytxt_core/browser/themes.rs) demonstrates one saved view: a current local list over a fixed query in one confirmed drawer. The definition, list and query share one document and read frontier. **Read themes** explicitly confirms the source on opening the view, even for a pin in the selected profile’s drawer. Confirmation belongs to that mounted address, not the profile. A different address or a reload starts unconfirmed. Separate `org.example.daytxt.theme` datums contain named stylesheets, not the applied shell facet. The results are a snapshot of the local index, not a subscription. Reading a theme cannot apply it. Applying it explicitly goes through the existing shell validator and settlement, independent of light/dark mode. The projection is refreshed after local edits or on request; drawer standing is watched separately. Generic document and datum presentation, arbitrary view interpreters, profiles selected automatically across twins, and restoration of private rows after reload are not part of this slice.

A later twin proof must boot without Intxt, retain its entries, re-enable locally and recover without a configuration write.
