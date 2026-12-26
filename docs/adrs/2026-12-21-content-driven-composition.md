---
status: accepted
date: 2026-12-21
alias: ADR 091
related: [browsing-and-composing-in-daytxt, portable-queries-and-coverage, tiles-primitive]
---

# Content-driven composition in the shell

**Status:** Accepted, 2026-12-21. The separation of definitions, evaluation and rendering is the
decision. The sample contracts and fields are an experimental first profile, not a Pegboard standard
or new cartridge ABI. Only the two built-in note presentations in §6 are needed on Thursday.

See [FDR 010](../fdrs/2026-12-21-browsing-and-composing-in-daytxt.md), [ADR 090](2026-12-21-portable-queries-and-coverage.md),
[the Intxt context proposal](../scratch/intxt-context-and-composition.md) and [FDR 005, tiles](../fdrs/2026-10-23-tiles-primitive.md).

## 1. Context and decision

A drawer should be able to ask “show these notes as tiles” without shipping code. A reader should be
able to turn that into a personal list, and a CLI should be able to use the selection without a tile
renderer. At the other extreme a gallery may want its own timeline and tools, or to replace just one
image preview. A PDF preview shouldn't have to take over a file browser.

**Store the query, the presentation and, only when needed, the arrangement of uses independently.**
A query selects; a presentation binds typed inputs to a rendering contract; a composition names and
orders occurrences. The trusted host resolves each occurrence under the reader's authority. A Body orders
significant subjects, not panels. None of these relationships lists a document in a drawer or grants
access to it. Use the same interpreter for the shell's default lists and saved variations.

A single combined “view” record would force copies of a query to diverge. Requiring an application for
every list makes editing depend on its author. A universal UI tree would instead force music playback,
PDF picking and timelines into one vocabulary. Keep small versioned contracts: a terminal might implement
a labelled list, Clay can implement tiles, Pegboard could supply a richer composition, and an application
can own a whole surface and its own queries. No common DOM, template language or rendering IR required.

### Authoring is not the rendering protocol

Borrow the [Obsidian Bases view menu](https://help.obsidian.md/bases/views) distinction between choosing
a layout, choosing displayed properties and filtering. A possible inspector for the profile below:

```text
In           Research drawer              ← trusted context, not supplied by the layout
Match        Has note                     ← edits Q
Return       All note slots               ← edits Q
Show as      List  /  Tiles               ← selects a presentation
Label        Document and slot            ← property available on this row type
Detail       Datum key  /  Hidden         ← optional list property
```

`contract` is the stable name behind **Show as**. `bindings` records choices from a finite set, not
expressions. The contract supplies the allowed roles and defaults. Intersect its property catalog with
the query's output type, available readers and current authority. For datum rows the adapter knows how
to produce “Document and slot” and “Datum key”; those are not assumptions every collection must meet.
A drawer row has neither a slot nor a datum key. The editor must not offer impossible choices or require
people to write `rowIdentity`. Omit optional choices when the default suffices. Don't add computed
properties, field-path evaluation or a programming language to implement this picker.

The [old stateless ViewSpec](../../src/daybook_types/view.rs) deliberately **excluded** bindings,
templates and layout primitives. It carried concrete semantic nodes such as List, Card, Text and Button,
with unique IDs, bounded depth/count and validated event names. Use that boundary, not its legacy types:

```text
Q + presentation choices → authorized typed rows → resolved visible items → host renderer
X/main, list             → {label: "X… · main", detail: "org.example.note/main", intent: openSubject}
```

The host retains the exact subject and version behind the item ID. A renderer needs neither the query
nor a data reader. For Thursday built-in renderers consume resolved items directly. Later a Pegboard
surface could lower those items into a validated, non-DOM visual vocabulary; a stateless presenter
could produce a similar output under [ADR 027](2026-11-05-cartridges-nodules-and-operation-contracts.md).
Validate structure and event targets before rendering and authorize actions on invocation. Never store
the resolved tree as the presentation, run an action while painting it, or require an IR for custom micros.

## 2. Data on disk

Put [query Q](2026-12-21-portable-queries-and-coverage.md) at `org.example.daytxt.query/notes` in document V.
Add two values under the **same** new tag `org.example.daytxt.presentation`, slots `list` and `tiles`.
They can be opened by their own [datum references](2026-11-10-references-and-urls.md). The examples use `self`
for V; an external reference uses the other document's ID. A `DatumPin` can also specify `heads`.

```json
{
  "$type": "org.example.daytxt.presentation",
  "version": 1,
  "source": {"ref": "dtxt:datum:self/org.example.daytxt.query/notes"},
  "contract": "org.example.daytxt.list.v1",
  "bindings": [
    {"role": "label", "via": {"$type": "org.example.daytxt.rowIdentity", "empty": true}},
    {"role": "detail", "via": {"$type": "org.example.daytxt.rowKey", "empty": true}}
  ]
}
```

```json
{
  "$type": "org.example.daytxt.presentation",
  "version": 1,
  "source": {"ref": "dtxt:datum:self/org.example.daytxt.query/notes"},
  "contract": "org.example.daytxt.tiles.v1",
  "bindings": [
    {"role": "label", "via": {"$type": "org.example.daytxt.rowIdentity", "empty": true}}
  ]
}
```

**Schema ownership.** Register the two definition Lexicons and their member declarations
at node boot on both hosts, independent of Lab, Slides or the chosen renderer. This is a real prerequisite:
[Cabinet's write pipeline](../../src/big_cabinet/doc/pipeline.rs) requires a schema for each tag, while
an unrecognized value can still travel. [WebNode](../../src/big_node_web/node.rs) registers a note
schema; [native](../../src/daytxt_native/lib.rs) currently supplies no shell registrations. Check the
note schema is available on both too; do not register a tag twice or assume a permission declaration
installs its schema. Cabinet checks the write and stored shape, **not** whether the referenced query
is runnable here. The resolver checks that on every open, including synced and locally edited values.

`source` must name a query, `contract` names behavior, **not** an installed implementation, and
`bindings` has at most one entry per role. The two contracts take keyed datum rows plus coverage;
`label: Text` is required, `detail: Text` optional on a list, `preview: ImageRef` optional on tiles.
`rowIdentity` formats a short document ID plus slot; `rowKey` formats the whole key. They need no
values. The full row key and pin, never a label, identify the selection. Both support `openSubject`.
A note currently carries [a value, not a title](../../src/micro_lab/drawers.rs); don't fetch HTML to
invent labels. An untitled note is still a note.

### Richer bindings (extension examples, not prerequisites)

These are proposed `bindings` entries. Each `via` member has a known input, output, dependencies and
missing-data rule. The author never supplies a property evaluator, executable URL or fetch budget.

```json
[
  {"role": "label", "via": {"$type": "org.example.daytxt.intxtTitle",
    "key": "org.example.intxt.title/main", "fallback": "rowIdentity"}},
  {"role": "detail", "via": {"$type": "org.example.daytxt.documentPaths",
    "tag": "org.example.daybook.dpath", "format": "allSorted"}},
  {"role": "preview", "via": {"$type": "org.example.daytxt.thumbnail",
    "key": "org.example.gallery.preview/small"}}
]
```

- `intxtTitle` reads exactly that key on the row's document at the row's heads and validates
  [Title.title](../../src/intxt_core/generic.rs) as text. Display as text, never markup. Use the
  identity fallback while unavailable. Do not interpret a similarly named field on arbitrary data.
- `documentPaths` takes the authorized [Dpath claims](../../src/big_cabinet_core/dpath.rs) on that
  document, validates their slots and joins them in byte order as text. These are document labels, not
  proof the path targets this slot. A target-specific binding would need to validate `targets` and pins.
- `thumbnail` requires a proposed preview reader returning a typed, size-bounded image reference. That
  datum, its bytes and the original are separate demands. Access to the first doesn't grant the others.

Use the first two together on a list, the first and third on tiles. Only ask for bindings declared by
that use. Optional enrichment never changes membership, ordering guarantees or coverage. Missing optional
input leaves a placeholder; a required role without a value or declared fallback is unavailable for that
row, not an empty query. To require thumbnails for membership change Q, not a display binding.

### When there really are several uses

No board record is needed to switch viewers. A later `org.example.daytxt.composition/home` could say:

```json
{
  "$type": "org.example.daytxt.composition",
  "version": 1,
  "uses": [
    {"id": "notes", "view": {"ref": "dtxt:datum:self/org.example.daytxt.presentation/list"},
     "onSelect": "openSubject"},
    {"id": "highlights", "view": {"ref": "dtxt:datum:self/org.example.daytxt.presentation/tiles"},
     "onSelect": "openSubject"}
  ]
}
```

`uses` is ordered; IDs are unique, stable within the composition, and survive reordering. Store local
selection by the composition address and use-ID path. Two uses can reference the same presentation and
share a feed without sharing selection. Neither can change the other's grants. `openSubject` requests
navigation to the selected subject in this use, not a callback with arbitrary arguments.

## 3. Opening `V/list` through drawer A

These are proposed responsibilities on the existing services, **not** an assertion that a shell
resolver or portable collection endpoint already exists.

| Owner | Input → check → output |
|---|---|
| Trusted router | Explicit address, pin and chosen context → establish invocation and disclosure ceiling → visit ID and generation. Direct opening does not import incoming drawer preferences. |
| Cabinet | Authorized [ReadDatums](../../src/big_cabinet/doc/read.rs), named keys only, `optimistic: false` → verify reach, heads and gate → values with versions. Operate only on `Accepted`. |
| Host resolver | Decode presentation version, check source tag, role uniqueness, contract, bindings and action vocabulary → typed use or an unsupported placeholder. Resolve `self` against V, never drawer A. |
| Query evaluator | Load Q through the same read gate, type-check and bind `here=A` per [ADR 090 §3](2026-12-21-portable-queries-and-coverage.md) → authorized selector, result type and coverage needs. Reject a drawer-set output for this datum-list contract. |
| Host collection adapter | Acquire the selector under the actual consumer's authority → leased membership/version rows plus explicit progress and coverage. Never turn an unavailable feed into an empty collection. |
| Binding readers | For visible rows only, derive permitted key/byte needs → typed display values or fallback. Verify generation, row identity and heads again before attaching asynchronous results. |
| Renderer and router | Render keyed rows and partial status → emit a known intent and row key. Router checks that it still belongs to this use, reauthorizes the target and opens that exact address. |

In one resolution pass, the first **current** read in each document establishes the heads for all
other current reads there. Explicit pins are independent reads and never seed that cache. Thus L and
Q normally come from the same version of V; a pinned L pointing to an unpinned Q follows Q at current
heads. Pin Q explicitly to freeze its definition. Never substitute current for a missing pin or imply
a cross-document snapshot. On change resolve again under a new generation, retaining drafts separately.

**Concrete data path.** For the built-in list, the trusted adapter constructs
[`DatumSelector` and `Authority`](../../src/clay_cabinet/datums.rs), calls `DatumFeeds::acquire`, and
holds `DatumLease` while mounted. The drive loop polls Cabinet, folds replay through `caught_up` and
publishes `(DocId, DatumKey) → {doc_heads, version}` to a [projection](../../src/clay_collection/lib.rs).
A limit on that poll isn't a bound on the bootstrap. Use this path for the small local proof. The host
must supply coverage separately; local replay is not complete remote membership. List and tiles read the
same rows without a note read per cell. Treat a denied feed as revoked, an unavailable projection as
needing a new bootstrap. Drop demand on last unmount; share only within ADR 090's authority boundary.

Suppose X/main arrives at H1, then updates to H2 while a title read is outstanding. Discard the H1
response, invalidate the binding and ask at H2 only if still visible. A removal clears X/main's fields,
selection and pending actions. A reset or revoked grant also retires the generation and purges derived
state before another render. Never reuse a cached title as proof of access. Bound any enrichment via
ADR 090's scheduler; a one-key `ReadDatums` can still require the whole document. For Thursday read the
note only on deliberate open. Generic source and Slides must use the same selected key.

## 4. Resolving homes and providers without transferring authority

- Start at the explicit resource. For a drawer home, require a bounded reader-visible, endorsed pointer;
  an arbitrary contributor cannot elect itself. Until that exists open an explicit presentation or use
  the generic browser. Do not put private configuration on relay-readable metadata. Resolve only visible
  sections, sharing aggregate limits on reads, expansion depth, bytes and fan-out. Stop cycles on the
  active address path, not all repeated uses. Keep inspection and navigation outside a custom root.
- Match the reader's explicit choice, then compatible recommendations for this use, then local defaults.
  Verify contract version, row type, required roles and interactions against the host's known capabilities.
  A PDF viewer need not support region picking. On ambiguity ask; if unsupported offer **Browse underlying
  data** as a separate action. Never rewrite a mandatory gallery as a list or install suggested code.
- Carry unfamiliar properties and union members losslessly as in [ADR 090 §2](2026-12-21-portable-queries-and-coverage.md).
  A new required role, input meaning or interaction needs a new contract/member, not a silently ignored
  option. Unknown required behavior disables that use, not its siblings or Q. Preserve the original for
  another client; refuse an edit that cannot preserve or safely relocate unknown references.

**Trusted path.** The [web host](../../src/daytxt_web/shell.rs) holds distinct operator and guest ports;
[native](../../src/daytxt_native/lib.rs) uses the operator during installation. Build trusted browsing,
management and consent on the host side. Neither `micro_shell` nor a replacement panel acquires an
operator handle by occupying a [shell socket](../../src/micro_shell_manifest/lib.rs). A received
description is data. No generic privileged query, arbitrary URL, style interpolation or callback into
which results, IDs, enabled actions or counts could leak.

**Guest path.** A provider is a new consumer even for a single preview. Verify its live handles and
permitted context before disclosing the subject. For a collection, obtain a separately scoped projection
via [ADR 017](2026-10-23-clay-collection-substrate.md); a granted guest can use [use_rows](../../src/clay_mdk/hooks.rs)
and local filtering, not expand upstream coverage. For Slides the handoff is one authorized
`(drawer context, document, key, pin?)` on explicit Open with, not the list. Use a parameterized
[PresentationSlot](../../src/clay_mdk/hooks.rs) and [typed input](../../src/clay_mdk/context/view.rs)
on a separate viewer endpoint. This keeps the subject out of the shell's generally callable `OPENED`
lookup. Props are data, not isolation. The guest reads through its own bound handle. Check write
authority separately on Save. If that handoff can't be scoped, keep
the trusted source viewer and report the limitation. Passing a single ID doesn't narrow an overprivileged
micro. [Slides declares](../../src/micro_slides_manifest/lib.rs) both per-drawer access and a steward
option covering current and future drawers. For the proof grant only the required drawer and note access;
verify the effective handle, not just the manifest. An all-grants development seed is not that proof.
[Current Slides](../../src/micro_slides/deck.rs) scans for the first HTML note; that must not run as
fallback for a targeted open. Keep bundled-example mode explicit.

Reuse [installed endpoints](2026-11-04-manifest-declared-collections-and-lazy-capabilities.md) and
[layout contributions](../../src/micro_layout_manifest/lib.rs) where suitable. Do not persist a `Link`,
register each row, or change [global dependencies](../../src/daytxt_core/requirements.rs). Two mounts of
one [micro incarnation](2026-11-18-cartridge-surfaces-and-the-micro-manifest.md) are not isolated. Untrusted
contextual code, acquisition and permanent registration remain [deferred](../scratch/clay-pr-ledger.md).

## 5. Vary, save and reopen

Keep an in-memory overlay keyed by original address and observed versions. A reader of A can switch to
tiles or vary Q without write authority. Revalidate and rebind the draft before preview; Reset discards
it. Nothing is persisted by navigation, mounting, pinning a link or changing a control.

**Save changes.** Show the affected addresses, drawer used for each write and known sharing implications.
A label edit changes L alone; changing Q changes every unpinned use following Q. Recheck write grants,
validate resulting records, then submit one [WriteDatums](../../src/big_cabinet_core/doc.rs) per document
with explicit `drawer`, changed keys and `IfDatumsUnchanged` for their observed versions (or
`IfDocUnchanged` for a document-wide invariant). A conflict preserves the draft and offers comparison
or copy, not an `AtCurrent` retry. Never write through a historical pin implicitly. Record each receipt;
local acceptance isn't peer synchronization. No atomicity across documents.

**Save a copy.** A reader changes Q to select only `org.example.note/main` and chooses personal drawer P.

1. Ask whether to keep **A specifically** (`drawers([A])`) or keep `here` relative to the next use.
   Show the resolution and the fact that a fixed source discloses A's identity. A link saved in P naming
   A still requires an approved binding for A when reopened; P is storage, not a grant. Preview retained
   external references and audience. Do not automatically broaden incoming content to personal drawers.
2. Copy the changed query and selected presentations together. Map old addresses to new slots, rewrite
   internal references to `self`, and resolve retained external `self` links against their **old** document
   before moving them. Preserve external pins. Do not silently retarget a pin to heads in another document.
   No results, handles, grants, scroll state, caches or running code in the copy.
3. Use [PutDoc](../../src/big_cabinet_core/drawer/service.rs) with P and no existing doc, then write the
   mapped keys together to the returned document with a checked base. These are **two operations**.
   [AddedDoc.listed](../../src/big_cabinet_core/drawer/views.rs) can be false. Don't promise a listing
   or successful save on creation alone. If writing fails keep the draft and created ID for recovery;
   never blindly create another. Use a destination supporting both actions for Thursday.
4. Reopen the new address through the normal resolver. Verify the selected keys changed and V didn't.
   Store personal definitions and preferences as ordinary synchronized data. Twins recheck software,
   access and availability; preferences are neither installation nor consent.

## 6. Thursday proof and limits

Persist Q, L and T. Show the same keyed note rows and partial status in both, change one match and
observe both update. Save a reader's variation to P, restart and reopen it. Exercise a stale write,
unknown binding, missing pinned definition, second matching deck and [guest denial](../../src/clay_node/e2e/scoped_drawers.rs).
The denied guest must receive **no** subject, even when the trusted list works. No board interpreter,
thumbnail service, dynamic code, general field language or cross-twin synchronization required.

**Review outcome.** Copy the active presentation with its query by default; include siblings only by
choice. Pin dependencies explicitly. A drawer-scoped Slides handoff is sufficient for Thursday, not a
claim of document isolation. If only a broader grant is available, report that proof blocked. Home
endorsement follows ADR 090 §8. The Pegboard substrate and contextual code remain separate decisions.
