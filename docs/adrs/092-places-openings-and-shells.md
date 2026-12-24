# ADR 092: Places are datums

**Status:** Proposed, 2026-12-24. Nothing here is built. It replaces this record's first draft, which
made the `shell.panels` collection the source of places. That collection is rebuilt on each device
from the manifests installed there, so nothing a person did to it could reach their other devices.

Uses the words of [FDR 006](../fdrs/006-shell-grammar.md) and the navigation of
[FDR 010](../fdrs/010-browsing-and-composing-in-daytxt.md). Builds on
[references](035-references-and-urls.md), [queries](090-portable-queries-and-coverage.md) and
[presentations](091-content-driven-composition.md). Amends [ADR 058](058-the-navigation-rack.md) §2.1
for hosts that have their own Back and Forward.

## 1. The decision in short

- A **destination** is a value: what to open, with nothing about who offers it. It has exactly one
  written form, its **address**. The router understands destinations and nothing else.
- A **place** is a datum that gives a destination a title. A micro, a drawer's author and a person all
  write the same datum. What differs is the document it sits in.
- A **sidebar entry** is a datum that arranges one destination for one person: its order, a title of
  their own, or hidden.
- A person's entries, and the places their micros offer, live in one **shell document**, in a
  **personal drawer** their devices share. The sidebar is a projection of that document.
- An **opening** is a destination plus what this device is doing with it: scroll, selection, draft. It
  is never a datum.

Not every place is a document. A place made to be shared is one. A place a micro offers is a datum in
your shell document. Pinning something that already exists only adds an entry.

## 2. The datums

All are `#[macros::datum]` types under `org.example.daytxt`, open objects with `extra`, declared in
`daytxt_views` beside `Query` and `Presentation`, and registered at node boot by the same
`daytxt_views::registration()`.

### Destination (an open union, used inside the others)

| Member | Fields | Opens |
|---|---|---|
| `…daytxt.openSurface` | `surface`, `props?` | a view some micro provides |
| `…daytxt.openDrawer` | `drawer`, `section?`, `with?` | a drawer; `section` is `notes`, `documents`, `people` or a later one |
| `…daytxt.openDocument` | `document`, `in?`, `with?` | a document |
| `…daytxt.openDatum` | `datum` (a `DatumPin`), `in?`, `with?` | one datum, at its current or pinned version |

- `surface` is an NSID, never a micro's id. It is the `implements` name a view endpoint can already
  declare in its manifest, and `requirements.rs` already finds a view's provider by it. Renaming or
  replacing the micro leaves every link working.
- `props` is admitted against the `props` Lexicon that the view endpoint already declares.
- `in` is the drawer the thing is opened *in*, a query's `here`. It is context, not permission: every
  read is made with the reader's own access.
- `with` names a surface to show it with (FDR 010's "Open with"). Absent, the content decides (§5).
- A drawer is named by its `DrawerId` alone. The device looks up the descriptor among the drawers it
  knows; a drawer it doesn't know is one it can't read.

These four are today's `browser::route::Destination` plus a surface. A saved view needs no member of its
own: it is `openDatum` on a presentation. `NewNote` stays out, because an unsaved draft has no address.

### Place: `org.example.daytxt.place/<slot>`

```json
{
  "$type": "org.example.daytxt.place",
  "title": "Changes",
  "opens": {
    "$type": "org.example.daytxt.openSurface",
    "surface": "org.example.dayframe.intxt.changes"
  },
  "offeredBy": {"authority": "org.example.dayframe.intxt", "version": 3}
}
```

`offeredBy` is present only on a place a micro offered. Its slot is then an NSID under that micro's
authority (`org.example.dayframe.intxt.changes`), so two devices installing Intxt write the same datum
rather than two. One surface can back many places by giving each its own slot and `props`, such as one
per repository. Anywhere else the slot is `main`, or whatever the author likes.

A place may not open another place. The resolver refuses it rather than following a chain.

### Sidebar entry: `org.example.daytxt.sidebar/<address of what it opens>`

```json
{
  "$type": "org.example.daytxt.sidebar",
  "opens": {
    "$type": "org.example.daytxt.openDatum",
    "datum": {"ref": "dtxt:datum:self/org.example.daytxt.place/org.example.dayframe.intxt.changes"}
  },
  "order": "a4",
  "title": "Forge"
}
```

| Field | Meaning |
|---|---|
| `order?` | A key between its neighbours' keys, so moving one entry writes one datum. Equal keys fall back to the slot. |
| `title?` | The person's name for it. Absent, the place's own title is shown and follows its author's changes. |
| `hidden?` | Keep it out of the sidebar. |

The slot is the address (§4) of `opens`, without the leading `#/`. Pinning the same thing on two
devices therefore gives one entry.

### Shell: `org.example.daytxt.shell/main`

```json
{"$type": "org.example.daytxt.shell", "empty": true}
```

It marks the document as a person's shell document. Its optional `home` is a Destination: what `#/`
opens, if not the shell's own home. That one field is how somebody makes Intxt the first thing they see.
The arrangement weights and the theme belong in this document too, but move separately.

### A view someone made: one document

```text
document V, in a drawer they can write
  org.example.daytxt.query/notes         what to select (ADR 090)
  org.example.daytxt.presentation/list   how to show it (ADR 091)
  org.example.daytxt.place/main          title "Reading list",
                                         opens self/…presentation/list, in <the source drawer>
```

The title travels with the view, so a person it is shared with sees the same name without having made
an entry for it.

## 3. Where they live, and who writes them

| Place | Document | Written by | When |
|---|---|---|---|
| Offered by a micro (Theme Lab, Settings, Intxt's changes) | the person's shell document | the host, from what the micro declares | install and upgrade |
| Made by a person | its own document V, in a drawer they choose | the shell, for them | Save a copy |
| Offered by a drawer | any document the drawer lists | anyone who can write that document | whenever they like |
| Pinned: a drawer, a note, somebody's view | no place; an entry in the shell document | the shell, for them | Pin |

**The personal drawer.** The shell founds one drawer and puts the shell document in it. The device
remembers `{drawer, document}` in its local store. It is not the node's default drawer: that one can be
shared, and inviting a friend to it would hand them your sidebar. Views you save go to the personal
drawer unless you choose another.

It is also not a cartridge configuration document ([ADR 044](044-cartridge-configuration-documents.md)).
Those are found by cartridge id, and today's built-in and bundled micros have a stand-in local
namespace that is to become the node's own, so the same micro would have a different id on each device.
Micro authorities are the same everywhere, which is why places are keyed by them.

**A second device** joins with what exists already: invite it to the personal drawer as an editor, then
choose "Use this as my setup" there. The device takes the drawer's shell document as its own, copies in
entries it has that the document lacks, and offers its micros' places to it. Twin enrolment
([ADR 056](056-node-relationships-drawer-roles-and-the-default-topology.md) §3) would later do the same
two steps without an invitation.

**Micros never touch the shell document.** They declare places in the manifest, and the host writes
them after checking that each slot is under the micro's authority:

```rust
.view::<Changes>()   // implements org.example.dayframe.intxt.changes
.offers_place("org.example.dayframe.intxt.changes", |at| Place::of("Changes", at.own::<Changes>()))
```

There is one host operation, `offer_places(authority, version, places)`. It writes the ones that differ
and deletes that authority's others. If any stored place of that authority has a newer `version` it
does nothing, so a device that is behind can't undo an upgrade. An installer routine (ADR 050 §5, still
unbuilt) that computes places, one per connected forge say, will return them to this same operation.

## 4. Addresses

An address is a destination in a URL fragment. The site stays static and no server sees what is opened.

```text
address = "#/" [ what ] [ "?" key "=" value *( "&" key "=" value ) ]
what    = "app/" surface
        | "drawer/" drawer [ "/" section ]
        | "doc/" document
        | "datum/" document "/" tag "/" slot
keys    = in, heads, with, props        in this order, only where the member has the field
```

```text
#/                                                      home
#/app/org.example.dayframe.intxt.changes                Intxt's changes
#/app/org.example.dayframe.intxt.changes?props=%7B%22repo%22%3A%22townframe%22%7D
#/drawer/zDrawer/people                                 a drawer's People tab
#/doc/zNote?in=zDrawer                                  a note, opened in a drawer
#/datum/zView/org.example.daytxt.place/main             a view somebody made
```

- Tag, slot and heads are written exactly as in a `dtxt:datum:` reference (ADR 035). `props` is JSON
  with sorted keys, percent-encoded. Everything has one spelling, so equal addresses are equal text.
  That is what lets an address be a slot and mark the current sidebar entry.
- **Nobody assigns a path.** Every id in an address already exists: a document or drawer id, or an NSID
  under an authority the micro holds. There is no registry and no collision to resolve, and retitling
  a place changes no address.
- A place offered into your shell document is opened as what it opens. The bar shows `#/app/…`, which
  works for other people, not the id of your private document.
- "Copy link" leaves out `in`. "Copy link in this drawer" keeps it. No address carries a credential.
- Friendly names (`#/my/reading`) can come later as a `name` on the sidebar entry. They would be
  private to the person, and two entries with one name would ask which was meant.
- On native the same text follows the app's own scheme. A desktop shortcut, a home-screen icon and a
  widget each store an address and nothing more.

## 5. How it flows

**From datums to the sidebar.** The host watches the shell document through the datum feed the drawer
lists already use, and reads the values that changed. For each entry and offered place it works out a
title, an address and whether a provider is installed, then publishes rows to a local `shell.places`
collection. The shell micro renders rows and never holds the document.

1. Entries that aren't hidden, by `order`.
2. Then offered places with no entry, by title, if this device can open them. A new micro shows up
   without anything being written to your arrangement.
3. A pinned place this device has no software for stays, dimmed, and says what it needs.

Before the node answers, and in a shell with no node, the rows come from the installed manifests.

**From an address to the screen.** A sidebar press, a link, Back and a pasted address all do this:

1. Parse. Text that isn't an address is an error page, not home.
2. If it is a `place` datum, read it and continue with its `opens`, with `self` as that document.
3. Choose what shows it. `with` wins; otherwise:

   | Content | Shown by |
   |---|---|
   | surface | its provider |
   | drawer, document | Cabinet |
   | presentation | its contract: a built-in list or tiles, else the surface of that name |
   | any other datum | the generic reader |

4. Find the surface's provider in the installed manifests. If several have it, ask.
5. Read with the reader's own access, in the drawer `in` names.
6. Show it, or say which of these happened: **no software for it**, **not here** (not arrived, or not
   shared with you; we often can't tell which), **a kind this version doesn't know**. None of them looks
   like an empty list.

The host keeps handing the shell's stack random tokens, as `browser::route` does now, so a guest shell
can't read document ids off it. The host alone turns tokens into addresses.

**Back and Forward.** On the web every visit is a `pushState` with its address. Choosing another row of
the same list replaces instead. The history entry holds the opening's id, and the opening's state is
kept in this tab's session storage, so reload returns to the same scroll and selection. Native keeps
the shell's stack and buttons over the same openings.

**Save a copy.** Create V in the chosen drawer, write query, presentation and place in one write, then
write the sidebar entry. If the second step fails the view exists and can be pinned again; if the first
fails the draft is kept. The original is never touched.

**Uninstall** changes no datum, since another device may still have the micro. An offered place with no
provider leaves this device's sidebar unless it was pinned. "Forget this place" deletes it everywhere.

### When two devices disagree

| Both | Result |
|---|---|
| pin the same thing | one entry |
| edit different fields of one entry | both survive |
| edit the same field | Automerge picks one, the same on both |
| move entries to one spot | equal `order`, settled by slot |
| one unpins, one edits | unpinned |
| run different versions of a micro | the newer version's places stand |

## 6. Drawers and contextual apps

A drawer's page asks the drawer for documents carrying a `place` and shows them as further tabs beside
Notes, All documents and People. They are offered, never opened or pinned by themselves: anyone who can
write a document in the drawer can offer one. A drawer choosing its own front page needs an endorsed
pointer, which ADR 091 §4 leaves open.

So an Intxt board in the manner of a Notion database is only data in the drawer:

```json
{
  "$type": "org.example.daytxt.presentation",
  "version": 1,
  "source": {"ref": "dtxt:datum:self/org.example.daytxt.query/open"},
  "contract": "org.example.dayframe.intxt.board.v1",
  "bindings": [{"role": "label", "via": {"$type": "org.example.daytxt.rowIdentity", "empty": true}}]
}
```

The contract names a surface, so whoever has Intxt gets the board. Whoever doesn't is told what is
missing and can still browse the rows, because the query is ordinary data.

**Micro or contextual app** is a question of where the *software* came from, not the place. A micro is
installed by the person and may offer places into their shell document. A contextual app would be
recommended by a drawer and may only be a surface that drawer's own places name. The address and the
datums are the same. Fetching and trusting such software stays undecided (Intxt D111).

## 7. Shells, and where Intxt goes

Today Intxt registers in `layout.panels`, so it is a panel inside Layout and nothing can link to it.
It should have three things, in this order:

1. **A place.** Its view implements `org.example.dayframe.intxt.changes` and the manifest offers it. It
   is then in the sidebar and has an address.
2. **Content views.** Boards over a drawer, as in §6. An intxt is rooted in a drawer (D103), so opening
   one is `openDrawer` with `with: org.example.dayframe.intxt.review`.
3. **Its own frame.** A surface whose micro also registers it in `shell.roots` replaces the shell's
   frame rather than filling its content area. Its address has the same form.

Two experiences that share no chrome still share addresses, the shell document and drawers, and that is
the whole seam between them. A frame of its own must leave a way back; the host draws that, not the
frame. A **table** (FDR 006) is a set of openings under one frame. The tab, the window and the widget
are kinds of opening, and stay device-local.

`shell.panels` remains what it is good at: which views are installed here and which part of the frame
each can fill. It stops deciding what is in the sidebar.

## 8. What exists, what doesn't, and the order

| Needed | Today |
|---|---|
| Datum shapes, open unions, registration on both hosts | built, for `Query` and `Presentation` |
| Views named by `implements`, with typed `props` | built; only the navigation rack declares a name |
| Feed from node datums to a local collection | built, used by the drawer lists |
| `DatumPin`, `self`, `dtxt:datum:` | built |
| Presentation → layout | built for list and tiles; other contracts are refused |
| Shell configuration that syncs | **not built.** Clay's configuration documents are a device-local stand-in, whatever their comments say |
| Personal drawer, `offer_places`, "Use this as my setup" | not built |
| Addresses, browser history | not built. `?open=` takes micro ids |

1. **Addresses.** Destination, its text form, the resolver, browser history, and an `implements` name on
   each existing view. Needs no storage, and is useful alone.
2. **The shell document.** Personal drawer, the three datums, `offer_places` from manifests, and the
   sidebar as a projection. Intxt gets its place here.
3. **Save a copy**, pinning, hiding and ordering.
4. **A second device** using the same shell document. This is the proof that it was worth being datums.

After those: a drawer's own tabs, contracts supplied by micros, then frames.

## 9. Rejected

- **A document per place.** Fifteen documents to say what is in a sidebar, each with its own access and
  arrival, for places nobody will share separately.
- **Reading offered places straight from manifests.** Another device could not show or arrange what it
  doesn't have installed, and computed places would need a second mechanism.
- **One datum listing the whole sidebar.** Two devices adding different things would edit one list.
- **Random ids for entries.** The same pin made twice would be two entries.
- **Short names claimed by micros** (`#/intxt`). Somebody has to own the namespace, and a link would
  mean something else to whoever installed a different claimant.
- **Letting an upgrade rewrite entries.** It would undo renames and ordering. The offer and the
  arrangement are separate datums for this reason.
