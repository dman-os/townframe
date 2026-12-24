# ADR 092: Places, openings and shells

**Status:** Proposed (operator direction, 2026-12-24). Consolidates the shell vocabulary
already settled in [FDR 006](../fdrs/006-shell-grammar.md), [ADR 032](032-shell-micro-and-component-kit.md),
[ADR 058](058-the-navigation-rack.md), [ADR 059](059-web-components.md) and the configuration and
collection records ([ADR 044](044-cartridge-configuration-documents.md),
[ADR 031](031-manifest-declared-collections-and-lazy-capabilities.md) as amended by
[ADR 050](050-cartridge-surfaces-and-the-micro-manifest.md)), with the content-defined places of
[FDR 010](../fdrs/010-browsing-and-composing-in-daytxt.md), [ADR 090](090-portable-queries-and-coverage.md)
and [ADR 091](091-content-driven-composition.md). Where this record and those disagree, this one
proposes the newer term and says so; nothing here is implemented by the writing of it.

## 1. Context

The shell vision has three layers, and they were named before any of them was built. FDR 006
(2026-11-05) already separated a structural grammar (panels, sections, list-and-details, the
sidebar socket), a semantic grammar (tabs, tables, history, home) and universal seams (the
command palette, search convention, arc strip), under the purpose *"malleable in the way Emacs
is, while feeling like a browser."* ADR 032 built the structural layer and deferred the semantic
one by name: *"Tabs and history, keyed panel instances, tables beyond one default, and
alternative shells."* FDR 010 with ADR 090/091 (2026-12-21) then added a kind of place the
November grammar did not have: a place **defined by data in a drawer** — a query datum and its
presentations — pinned rather than installed.

The legacy `src/daybook_core/tables.rs` shows both the shape and the hole. Its hierarchy
(Window → Table → Tab → Panel) was stored as synced datums, and `TableWindow::Specific` already
bound a table to one particular window: disjoint contexts were a concept years before they were
a feature. But a `Panel` was an id and a title; *what it opened* lived in the Kotlin UI. The
arrangement could sync across devices while the contents of an opening could not be named,
linked, pinned or reopened anywhere else. ADR 032 §4 kept the useful half of that lesson —
configuration syncs, open-context state is device-local — without repairing the missing half:
**an opening needs an addressable place underneath it.**

Today the shell already avoids hard-coding its destinations. It reads the `shell.panels`
collection: each row is keyed by a contributor's registration id and holds a `Panel` datum
(title, sockets, lazy presentation links, whether it is home). Theme Lab and Intxt each declare
their panel row in their own manifest (`.contributes::<ShellPanels>(…)`), so the row is
materialised at install and reading it never starts the contributor; the shell mounts through
the row's link only while the panel is shown. What is still hard-coded is addressing *outside*
the process: the web shell opens micros by micro id (`?open=dayframe.theme-lab`, a name the
codebase is free to rename — Drawers became Cabinet on 2026-12-24 and broke such links), and
`browser::route` hands the shell stack random tokens that mean nothing outside the process.
There is no `Destination` for a saved view, no pinnable address, and no browser-history
integration. This record settles the vocabulary and the data, so that the code is the smaller
half of the work.

## 2. Decision: places are addressed, openings are occurrences, shells are replaceable

- **Place.** An addressable destination with a stable identity and a definition made of datums
  (§3). A place grants nothing: naming it is not authority over it, and opening it reauthorises
  under the reader's own grants, exactly as ADR 091 §3 already requires for `V/list`.
- **Opening.** One occurrence of a place, with device-local state: selection, scroll, draft
  overlay, presentation variant. A tab is an opening kind, not a synonym for a place. The same
  place may be opened in several openings at once, in one window or in several, and — later —
  as a window, a home-screen widget or a desktop shortcut. Opening kinds beyond the tab are
  vocabulary only in this record; the browser's second tab, opened from a pasted place address,
  is the first disjoint opening that already works for free.
- **Table.** FDR 006's word, kept: a named grouping of openings with its own arrangement. One
  default table exists today (the shell as built). A table may bind to one window, which is
  `TableWindow::Specific` under its new name.
- **Shell.** Whatever frames a table. The shell contract already anticipates replacement: the
  shell manifest is a crate consumers depend on *instead of* the shell micro, so an alternative
  shell can implement the same contract. A root that defines its own slots, chrome and
  collections — the direction agreed for Intxt on 2026-12-14 — is a compatible shell over the
  same places, not a fork of them.

### The seams (how disjoint stays reconnectable)

These five are the whole contract between disjoint experiences. They restate decisions already
made; collecting them here is the point.

1. **Stable names.** Every place has a route name or an identity-derived address (§4) that
   survives renames of the software that offers it.
2. **Context travels, authority does not.** An opening through a drawer names that drawer;
   every open reauthorises; a saved copy stored elsewhere grants nothing (ADR 091 §§3–5).
3. **Arrangement syncs, open-context does not.** Pins, order, sidebar contents and weights are
   configuration datums and sync (ADR 032 §4). The stack, open openings and drafts stay local;
   another device's openings may be listed, never applied (FDR 006).
4. **Shared subject is chosen, never ambient.** Openings that should share a selection do so by
   an explicit composition use (ADR 091 §2), not by being the same place.
5. **There is always a way back.** Inspection, navigation and the generic browser remain
   reachable outside any custom shell or table root (FDR 010). An unavailable application is
   not a missing document, and a denied place explains itself rather than opening empty.

## 3. Decision: places are programmed by datums, from three sources

Nothing that offers a place may be a special case in the shell or the router. There are three
sources of place definitions, and they differ in who writes the datum and where it lives — not
in how the shell treats the result.

| Source | Definition datum | Identity of the place | Who writes it, when |
|---|---|---|---|
| **Micro** (Theme Lab, Intxt's forge browser) | A `Panel` row in the `shell.panels` collection, declared in the manifest's `contributes` and materialised at install; dynamic rows are written by an init routine (`Initializer`, ADR 044 §7: once per node per revision) | Contributor + registration id (the collection row key) | The cartridge author, in the manifest |
| **Drawer** (a saved view `V/list`; an Intxt collection view in the bases style) | Datums in a document in the drawer: the query (Q) and its presentations (L/T) (ADR 090/091) | DrawerRef + document + datum key, optionally pinned to heads | The drawer author; **no install and no shell registration** — the resolver reads it through the Cabinet gate when opened |
| **User** (a pin; a saved-for-me variation) | A pin is one small datum in the shell's configuration document (`org.example.dayframe.shell.config`): place reference, label, order. *Defining* a new user place is ADR 091 §5's save-a-copy: a new document V′ in a writable drawer holding the copied Q and presentation | The pin's place reference; for a copy, the new document's address | The reader, in the UI |

[ADR 044](044-cartridge-configuration-documents.md) supplies the writing rules all three share:
settings and definition datums are always optional and nothing auto-populates them — an absent
datum means the contributor's declared default; a contributor that wants a datum present from
the start writes it from its init routine; uninstall keeps the configuration document, so a
reinstall does not lose the user's arrangement. Drawer places follow the same rule from the
other side: ADR 091's in-memory defaults are interpreted exactly like persisted Q/L/T, so
"vary" needs no new code path, only an overlay.

Two distinctions fall out of the table and are worth stating plainly:

- **Is each place a document?** Only drawer places are, because their definition must be
  authored, shared and authority-checked as drawer content. A micro place is a collection row,
  not a document; a pin is a datum, not a document. Conflating the three is what made panels
  seem to need either code or documents and nothing between.
- **Defining is not pinning.** Save-a-copy *defines* a place (a document somewhere). Pinning
  *arranges* an existing place into the sidebar or home (a datum in the shell configuration).
  FDR 010's left navigation — drawers, pinned destinations, recent history, applications, side
  by side — is then three of these sources read side by side, with history (FDR 006's still
  unwritten record) as the local list of openings.

Contextual applications are the drawer source with the provider resolved at open time: the
drawer datum names a root and its collections, and a compatible installed provider supplies
the shell. Acquiring that provider because content recommended it is Deferred ADR C in the
claytxt ledger — deliberately not decided here, and not needed for any place above to work.

## 4. Decision: routes name places, and the router resolves them like ADR 091 §3

The router is a trusted resolver, not a table of strings. It reads the same three sources the
sidebar does — `shell.panels` rows (without activating their contributors), the shell
configuration's pins, and drawer datums through the Cabinet read gate — and turns an address
into a visit: establish context and disclosure ceiling, resolve the definition, reauthorise,
then open. Unavailable, unsupported and denied are three different answers; none of them is an
empty place.

Addresses come in two forms, and keeping them apart is what makes renames survivable:

- **Route names** for micro places, claimed explicitly in the contributing datum (the panel
  row gains a route field; a name is a line of text the contributor chooses once). The shell
  refuses collisions. A micro id may change only if the route name is carried over, which is
  a datum edit, not a code change — the reverse of today's `?open=` by micro id.
- **Identity-derived addresses** for drawer places: drawer, document, datum key and optional
  pin, encoded in the fragment on the static site. There is nothing to register and nothing to
  collide. FDR 010's table applies verbatim: a direct opening survives as identity, an opening
  through a drawer survives as identity plus that context, a pinned collection survives as the
  definition's reference rather than today's rows. Portable references (`db+datum:` and kin)
  remain ADR 035's subject, still proposed; a shell route is a web address *for* a place, not
  the place's portable name.

Browser history follows the browser where the host has one (amending ADR 058 §2.1): a visit
pushes, previewing another row replaces, Back dismisses a temporary sheet before leaving and
Forward does not resurrect it, reload and a pasted address reopen the same place. Native hosts
keep the rack. Credentials, query contents and invitation secrets never appear in routes,
references or pins.

## 5. Thursday's slice, and what it deliberately leaves

In scope, because the demo must show the seam and not just claim it:

- `Destination::View` beside the existing contextualised kinds; the route codec for drawer,
  document, datum, pinned view and application destinations; panel rows carrying route names.
- Pins in the shell configuration, offered in the sidebar beside drawers and applications;
  removing a pin never deletes the place.
- Seeded Q/L/T interpreted like persisted definitions; vary Match/Return/Show as an in-memory
  overlay; save a *fixed* copy into a personal drawer (ADR 091 §5, two operations, draft kept
  on partial failure); reopen both the copy and the untouched original *by address*.
- The pasted address in a second tab as the demonstration of a disjoint opening.

Out of scope, recorded so nobody supplies them by accident: relative copies, cross-device
synchronisation of pins or history, opening kinds beyond the tab (window, widget, shortcut),
contextual acquisition of providers, and any general place-editor. The datum shapes above are
the editor's future input; Thursday needs exactly one writer (save-a-copy) and one seeded
author fixture.

## 6. Amendments to earlier records

- **ADR 058 §2.1** loses back/forward where the host supplies them; the rack remains on native
  and on hosts without their own history (installed web app).
- **ADR 032's deferred list** is discharged in part: tabs and tables are adopted as the opening
  and grouping words above; history, the command palette and alternative shells remain deferred,
  with alternative shells now defined as contract implementations rather than new work.
- **FDR 006** needs no correction: its structural layer is built, its semantic layer is adopted
  here, and its sync rule is seam 3. Its one open noun — "one OS window" — is now *tablebound
  opening kind*, to be named when a second opening kind is built.

## 7. Open questions

- Route-name scoping: one flat namespace claimed by panel rows, or scoped by contributor with
  a short display form? Collision refusal needs a UI answer (rename prompt) before a second
  author registers a place.
- The pin datum's exact shape, and whether pins live in the shell configuration document or a
  sibling facet of it (the theme sheet already lives beside the arrangement datum).
- Whether `Panel` gains the route field, or route names live in their own small collection
  the shell reads alongside `shell.panels`. The former is one datum to keep consistent;
  the latter is one more collection to pin.
- Keyed panel instances, deferred since ADR 032: two openings of one micro place with
  independent state need an instance key in the opening, local to the device. The drawer
  sources get this free (selection lives in the opening); the micro source does not.
- History's own record (FDR 006 promised one): what an entry is, when an opening earns one,
  and how "tabs from other devices" would ever be listed without being applied.
