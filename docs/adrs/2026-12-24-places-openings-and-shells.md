---
status: proposed
date: 2026-12-24
alias: ADR 092
related: [shell-grammar, shell-micro-and-component-kit, the-navigation-rack, browsing-and-composing-in-daytxt, portable-queries-and-coverage, content-driven-composition]
---

# Address content and tools; a trusted panel shows each

**Status:** Proposed, revised 2026-12-24 after operator review, and again after use: the arrangement in §4 was withdrawn. Consequences says what is built; the rest is a design, not a delivery report. The Lexicon names are experimental.

**Related:** [Shell grammar](../fdrs/2026-11-05-shell-grammar.md), [shell micro](2026-11-05-shell-micro-and-component-kit.md), [navigation rack](2026-11-25-the-navigation-rack.md), [browsing and composing](../fdrs/2026-12-21-browsing-and-composing-in-daytxt.md), [queries](2026-12-21-portable-queries-and-coverage.md), [presentations](2026-12-21-content-driven-composition.md), [Intxt's context design](../scratch/intxt-context-and-composition.md).

## Context

A reader wants to put “intxts”, a particular review, a personal Garden list and Theme Lab beside each other. On another device without Intxt, the arrangement must still be intelligible. Reinstalling Intxt must not rearrange it. Conversely, an Intxt review frame might own a whole window without owning the addresses of the things it shows.

The old [tables model](../../src/daybook_core/tables.rs) gave tables, windows, tabs and panels separate identities but no portable subject on a panel. FDR 006 separated structure from meaning. Keep that separation:

- A **panel** is still the unit guests supply. [Shell panels](../../src/micro_shell_manifest/lib.rs) declare compatible sockets: `Sidebar`, `List` (main content, not necessarily a list), `Details`, `Sheet`. A panel may fit several. `home` is a flag, not a class. There is no tool or document socket. A frame may itself host panels.
- [Theme Lab](../../src/micro_theme_lab_manifest/lib.rs) has no panel: it contributes an editor to a collection of its own, and the trusted Themes panel mounts it on one theme at a time. [Intxt](../../src/micro_intxt_manifest/lib.rs) contributes to **Layout**, whose [panel contract](../../src/micro_layout_manifest/lib.rs) is different. Neither declares a portable launch contract. A Clay **view endpoint** is mountable code, not a saved **view definition**.
- [Registration](../../src/clay_collection/registration/durable.rs) can survive restart, but installation scopes are replaced locally. A projected winner for a text key is not proof there was only one claimant. [Daytxt configuration bindings](../../src/daytxt_core/lib.rs) use `mock_documents()`, not synchronized Cabinet documents. Neither is the owner's navigation file.

## Considered options

1. **Promote every list panel to a route.** Cheap and close to the current sidebar. Loses user entries on withdrawal, conflates chrome with identity and needs registration even for a document. Rejected.
2. **One new document per destination.** Independent sharing, but manufacturing wrappers for every drawer, datum and tool duplicates their identities. A single global JSON settings tree has the opposite problem: no independent sharing or ownership. Rejected both.
3. **Locations as values; authored definitions and arrangements as addressable datums.** Put related datums in one document when they share an audience and edit boundary. Cross documents by explicit reference. Costs a resolver and a profile bootstrap. Chosen; the locations are built, the arrangements were withdrawn (§4).

## Decision

### 1. Name what is visited, independently of how it is drawn

A **location** is a value. A **view** is authored data about what to show. A **tool** is a contract for starting an experience *without supplying a subject*. A **navigation entry** gives one location a label and an identity in an arrangement. A **table** is an arrangement for a kind of work. (Entries and tables are words for the arrangement withdrawn in §4.) A **tab** is one local browsing context; a **visit** is one step of its history. Moving a tab between windows need not make a visit. A desktop shortcut starts a visit; it is not a running tab. A widget can be another host for the same view with its own state.

The useful test is **can I replace the implementation and still say what I was looking at?** “Intxts in this drawer” is a view, even when only Intxt understands its selection. A specific review is content. A forge browser launched with no repository, a camera or Theme Lab can be tools. A saved forge query is a view again. Do not encode a target as a tool name just because a guest draws it. Only an admitted implementation can *supply* a tool; anyone can *refer* to one. Neither installing a micro nor making a view requires inventing a new panel class.

### 2. Wire identities and routes

A location is one member of the following open union. Prefix each member's `$type` with `org.example.daytxt.`. `D` is `{drawer}`, the drawer's id. The node resolves its descriptor. A value or link from before that also carries `descriptor`: it is read and kept, and decides nothing. `P` is Cabinet's [`DatumPin`](../../src/big_cabinet_core/reference.rs): `{ref: "dtxt:datum:…", heads?: […]}`. Absence of heads follows current; never replace a missing pin with current. `through` is optional except on drawer locations.

| Member | Fields | Canonical fragment |
| --- | --- | --- |
| `drawerLocation` | `through: D` | `#/drawer/<drawer>` |
| `documentLocation` | `document: DocId, through?: D` | `#/doc/<id>` |
| `datumLocation` | `subject: P, through?: D` | `#/datum/<encoded-reference>` |
| `viewLocation` | `definition: P, through?: D` | `#/view/<encoded-reference>` |
| `toolLocation` | `contract: NSID` | `#/tool/<contract>` |

For doc, datum and view only, append `/via/<drawer>` when explicitly in context. Direct opening imports no drawer preference. Copying a contextual link discloses the drawer. Encode the canonical Cabinet text reference (including any heads and position) as **one** segment: ASCII unreserved bytes literal, all others uppercase `%HH`. Split before decoding, parse once, re-encode to verify canonical form. A view names the whole `org.example.daytxt.view` datum, not a position in it. No `self` outside its document. Carry unknown fields and members; refuse to emit a lossy address. These are static-site fragments, not a change to [ADR 035](2026-11-10-references-and-urls.md). Invitations, credentials, query bodies, drafts and Clay row tokens are never routes.

For example, `#/tool/org.example.dayframe.themelab.editor.v1` asks for a behavior, not a package: today Themes answers it, by opening Theme Lab on a new theme. A user's view address is derived from its document and immutable key slot. Allocate a UUIDv7 slot once for a new definition in a shared namespace; a new dedicated document can use `main`. Rename by editing `title`. Never reuse a retired slot for a different subject. A copy has a new address; pinning in navigation does not copy. Optional human aliases would be local to their owner, never canonical.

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

`through` on the location selects the path to **V**. `context` on the view requests a particular **source** for its presentation. Storing V in personal drawer P cannot authorize Garden. Confirm a source binding separately, check it against any fixed query, and refuse mismatch. A relative query needs a binding from the current use; never silently substitute the storage drawer. `self` in each record resolves against that record's own document. Follow ADR 091 §3 for read consistency, late answers and revocation. Save a variation by writing the view, selected presentation and copied query together, remapping internal links; preserve external pins or refuse an unsafe copy.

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

### 4. An owner's arrangement: built, tried and withdrawn

This section used to define a personal arrangement of navigation: a profile, tables and entries in one Cabinet document, projected into Home and the sidebar, with an editor on Home. It was built, the operator tried it and found it confusing, and on 2026-12-24 the editor, the profile adapter and its local bootstrap record were removed.

What survives is in `daytxt_views`: the address formats of §2, which the shell uses, and the profile, table, navigation, entry and view records, which are still registered but which no shell code reads. Home and the sidebar list the installed panels. An owner's own arrangement needs a new design. [An earlier version of this record](https://github.com/dman-os/townframe/blob/bce3e1567/docs/adrs/github.com/dman-os/townframe/blob/bce3e1567/docs/adrs/) (“Places are datums”) proposes one: a shell document in a personal drawer, with places that micros offer. It is not built, and its `#/app/…` addresses are not the ones in §2.

### 5. A trusted panel shows an address

An address says what to show. The trusted host decides which panel shows it. A guest can neither claim an address nor learn which one is open. There are two routes:

- **A tool** is bound to one panel of one local package. The binding is made against the admitted catalog **before** winner projection, and checked again against the live panel row: full installed identity, socket, and the view each link leads to. Matching a method, title, row key or arbitrary NSID claim is insufficient. No provider, disabled, incompatible and ambiguous are distinct answers.
- **A datum** opens the trusted panel for its kind. A theme opens in Themes. A kind with no such panel is refused with a reason, and so are document, drawer and view addresses until something can show them.

The panel receives the address inside the shell's own process and reads the content under its own access. If a guest is to draw or edit that content, the panel mounts the guest's view and hands it a typed value and a callback, never an operator handle or a public `OPENED` key containing the target. Two mounts of one incarnation are not isolation domains.

This is not a manifest extension: no package can declare that it opens an address. [Initializer](../../src/big_cartridges_core/manifest.rs) belongs to nodules. Bundled cartridges currently [use the node publisher](../../src/clay_node/operator.rs); equal bundle names on different nodes don't imply equal publisher IDs. A portable claim needs a publication and retention agreement first.

### 6. Tab history, frames and escape

One local tab has one stack of visits. Record the location and a local visit ID, not a panel instance. Adjacent previews replace; following a link pushes. Back first dismisses a temporary sheet; Forward never reopens it. Preserve selection, draft and scroll per tab locally. Resizing is not navigation. Where the host supplies history, mirror those operations into browser history, restoring both directions through the same trusted resolver. Suppress duplicate rack buttons by host capability (proposed amendment to [ADR 058](2026-11-25-the-navigation-rack.md)); keep them in native/standalone frames. A fresh address recreates the target, not a private session. [The web node lock](../../src/daytxt_web/e2e/drawers.spec.ts) serializes same-origin tabs today, so two simultaneous browser tabs are **not** evidence available for free.

A future table may request a frame contract; a compatible selected root could own the whole Intxt experience. Keep navigation requests, explicit subject handoff, trusted access controls, generic data inspection and recovery available outside it. A drawer may recommend an endorsed view, not install software or elect itself the shell. Contextual acquisition remains deferred. Follow [ADR 032](2026-11-05-shell-micro-and-component-kit.md) on device-local context versus synchronized preferences.

## Consequences

[Location](../../src/daytxt_views/location.rs) reads and writes addresses. [`Tools`](../../src/daytxt_core/tools.rs) binds four contracts: Settings, Themes, the theme editor and Cabinet. The [router](../../src/daytxt_core/browser/locations.rs) sends an address to a panel, and the shell's [`Place`](../../src/micro_shell/locations.rs) tells a native view which address it was opened at. On the web the address is in the URL and the browser's history follows the shell's visits, so a reload or a pasted link opens the same thing. Private rows are not restored after a reload.

[Themes](../../src/daytxt_core/browser/themes.rs) is the first use. It lists the looks that come with the app and the themes in the drawers this device can read. A stored theme has an address through its drawer, `#/datum/…/via/…`, which opens it in the editor. The editor is [Theme Lab](../../src/micro_theme_lab_manifest/lib.rs), a guest that Themes hands one theme's name and text, and that asks Themes to save. Applying a theme, saving it and sharing its drawer are three separate acts. Reading a theme never applies it, and applying one goes through the shell's own check.

Two plans record how this was reached: the [navigation slice](../superpowers/plans/2026-12-24-daytxt-navigation.md) and the [shell integration](../superpowers/plans/2026-12-24-daytxt-shell-locations.md). Their profile and arrangement parts are withdrawn (§4). Intxt is the next intended use; its [handoff](../scratch/intxt-shell-handoff.md) says what is there for it.

Not built: panels for documents and other datum kinds, saved views, frame contracts, and any proof across two devices.
