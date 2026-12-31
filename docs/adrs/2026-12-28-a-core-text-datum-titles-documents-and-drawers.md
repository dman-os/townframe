---
status: proposed
date: 2026-12-28
related: [participant-identity-and-drawer-association, keyhive-native-invites, places-openings-and-shells]
---

# A core text datum titles documents and drawers

**Status:** Proposed (2026-12-28). Operator decisions recorded the same day: the datum lives in the core
cartridge (`big_cabinet_core`, registered in `UNIVERSE`), title and description are separate items,
and the shell's `org.example.note` datum goes away in favour of it. The datum's name (`text`) is
provisional.

## Context

A drawer list today shows raw ids. `DrawerDescriptor` carries only `drawer`, `roles`, `accepts`,
`realmDefault`, `managerMeta`, `inventories` and `memberList` — no title, no description.
`DrawerView` (`listDrawers`) and `DrawerMetadata` (`describeDrawer`) carry no human name either.
The same gap applies to documents inside drawers: nothing says what a document is called except its
id.

Two text-shaped precedents already exist, neither sufficient:

- The shell's `Note` (`org.example.note`, `src/daytxt_views/lib.rs`) holds `{ value: String, extra }`.
  It lives in shell-tier view datums (the cabinet cannot depend on it) and carries no mime type, so
  readers cannot distinguish plain text, Markdown and HTML except by sniffing.
- The legacy facet design (`src/daybook_types/doc.rs` and `wit/doc.wit`) had the right shape: a
  `Note` facet carrying `{ mime, content }`, paired with `note-editor-config` / `note-mime-option`
  so conforming editors advertised which mime types they handled. Facets became datums; the mime
  field was lost in translation.

Titling is not a drawer problem only. Documents, drawers and profiles all need titles and
descriptions, and a single document can be inhabited by more than one system (an editor, a review
tool, a slides deck), each of which may need to title itself within that document separately.

## Considered options

- **String fields on `DrawerDescriptor`.** Smallest change, and the descriptor already flattens
  `Extra`. Loses because it bundles title and description into one record with one visibility,
  cannot use collaborative text merging, and only solves drawers.
- **Promote `org.example.note` to core as-is.** Loses because it has no mime field, so conforming
  editors and renderers cannot interoperate except by convention, and its authority namespace is
  the shell's.
- **A new core text datum: Automerge text plus a mime field, semantics by slot convention (chosen).**
  Editors and renderers target a datum by its mime value, as with the old facet editors. Title-ness
  and description-ness are slot conventions, not types, so the datum stays generic while every
  consumer finds what it needs by slot.

## Decision

### 1. The datum shape: `org.example.daybook.text`

Declared in `big_cabinet_core` and registered in `big_cabinet_core::UNIVERSE` before any embedder
datums (so an embedder cannot shadow it). The name `text` is provisional — it is a mime-identified
container for textual information, not necessarily plain text.

JSON wire form:

```json
{
  "mime": "text/plain",
  "value": "Kitchen remodel"
}
```

Rust declaration shape (following `lexicon-authoring`):

```rust
#[macros::datum(authority = "org.example.daybook", name = "text")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextDatum {
    /// Open media type string (e.g. "text/plain", "text/markdown", "text/html").
    /// Missing or unknown mime values are carried untouched and rendered as plain source.
    pub mime: String,
    /// Stored as a collaborative Automerge text, and a plain string in Rust and in JSON.
    #[cfg_attr(feature = "schemars", schemars(with = "crate::datum::Text"))]
    pub value: String,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}
```

Published Lexicon (`org.example.daybook.text.json`):

```json
{
  "lexicon": 1,
  "id": "org.example.daybook.text",
  "defs": {
    "main": {
      "type": "object",
      "required": ["mime", "value"],
      "properties": {
        "mime": { "type": "string" },
        "value": { "type": "string" }
      }
    }
  }
}
```

Sidecar (`org.example.daybook.text.schema.json`): `value` carries `"x-automerge": "text"`, from
the `JsonSchema` of `big_cabinet_core::datum::Text`. Writing a string therefore stores its difference
from the text the document holds, and two concurrent edits of one title merge. `Text` itself exists
only with the `schemars` feature, so the Rust field is a `String` and guests can use the datum too.

Rules:

- **Open object:** flattens `Extra`; unknown fields survive decode, storage and re-encode.
- **Open mime:** `mime` is a plain string, not a closed enum. An editor that does not understand a
  mime displays `value` as plain source text and preserves `mime` verbatim on write (carrying is not
  operating).
- **Default mime:** writers creating a plain title or note set `"text/plain"`. Markdown uses
  `"text/markdown"`; HTML (such as a slides deck) uses `"text/html"`.
- **Single-line display:** nothing refuses newlines in a `title` slot at write time; list renderers
  normalize/truncate for display so one bad edit cannot break a drawer list.

### 2. Slot conventions (`dtxt:datum:<doc>/org.example.daybook.text/<slot>`)

Semantics ride on the slot id, not on separate datum types:

| Slot | Meaning | Typical mime |
| --- | --- | --- |
| `org.example.daybook.text/title` | The document's own title | `text/plain` |
| `org.example.daybook.text/description` | The document's own description | `text/plain`, `text/markdown` |
| `org.example.daybook.text/main` | Primary body text (replaces `org.example.note/main`) | `text/plain`, `text/markdown`, `text/html` |
| `org.example.daybook.text/<system>.title` | Title owned by a colocating system | `text/plain` |
| `org.example.daybook.text/<system>.description` | Description owned by a colocating system | `text/plain`, `text/markdown` |

Rules for composition when several systems inhabit one document:

- A bare slot (`title`, `description`) belongs to the document itself. A colocating system must not
  overwrite it unless it is explicitly editing the document's own title.
- A colocating system namespaces its own display slots as `<system>.title` and
  `<system>.description`, where `<system>` is a lowercase segment (or dotted authority/name)
  documented by the system that owns the document shape.
- **Resolution order for a list/header:** when a view renders within a specific system's context,
  prefer `<system>.title`, then fall back to bare `title`, then fall back to the document id. Never
  infer a title from an unrelated slot such as `main`.

### 3. Drawer titling and placement

Title and description are **separate datum instances**, never bundled into one record, so they can
be edited and placed independently.

- **Under today's descriptor layout:** `DrawerDescriptor` sits on the descriptor document rooted in
  `Meta` (relay-readable). Placing `org.example.daybook.text/title` and
  `org.example.daybook.text/description` on that same descriptor doc means every reader that
  already syncs `DrawerRef.descriptor` receives them with zero extra documents, pointers or round
  trips.
- **Write authority:** `Owners` are the only editors of the descriptor doc (`MemberManagers` write
  `member_list` and `ManagerMeta`), so only an owner can title a drawer.
- **Visibility:** `Relays` read the descriptor doc, so a title there is not member-only. New drawers
  have a `Sensitive` root with one document under it (the descriptor's `sensitiveMeta`), which members
  read and relays cannot. A drawer that wants its title or description kept member-only would place it
  there instead: placement decides visibility, and the slot convention does not change. Nothing reads
  or writes one there yet. Older drawers have no `Sensitive` root. Anchors do not hold this document
  either, so a member who can only reach an anchor does not receive it.
- **After the descriptor folds into the drawer doc** (when Automerge rosters return): the
  convention is unchanged — `title` and `description` live on the drawer doc itself.

### 4. Profile titling

On a profile document (see [key DIDs and a referenced profile document](2026-12-28-key-dids-and-a-referenced-profile-document.md)),
`org.example.daybook.text/title` holds the display name and `org.example.daybook.text/description`
holds an optional bio/about text. No separate profile-specific string fields are introduced.

### 5. Service surfaces (`big_cabinet_core`)

Extend the read views with optional, nullable fields hydrated from the readable slots (returning
`None` when absent, unreadable or malformed — never an error at list time):

- `DrawerView` (`listDrawers`, `src/big_cabinet_core/drawer/views.rs`): add
  `title: Option<String>` so a drawer list renders titles without calling `describeDrawer` per row.
- `DrawerMetadata` (`describeDrawer`, `src/big_cabinet_core/drawer/service.rs`): add
  `title: Option<String>` and `description: Option<String>`.

`docs.writeDatums` writes them, as it writes any other text: there is no operation of the drawer
service for it. A drawer has two documents that can carry them, and who may write each is that
document's Edit root. The descriptor is written by the owners and read by everyone in the drawer, its
relays included. The cipherMeta document that the descriptor names is written by the curators and read
by the members, never by a relay. A reader who can read both is shown the cipherMeta one, field by
field.

The service fills in titles, not `KeylineDrawers::list_drawers`. Reading a title opens the drawer's
descriptor, which takes a lease and wakes whoever follows the document. The node's own passes list
drawers continually and need no titles. The service opens a descriptor again only once it has
changed.

### 6. Retiring `org.example.note`

`org.example.note` (`src/daytxt_views/lib.rs`) is superseded by `org.example.daybook.text`:

| Legacy | Replacement |
| --- | --- |
| `org.example.note/main { value }` | `org.example.daybook.text/main { mime: "text/plain", value }` |
| `micro_slides` HTML note (`org.example.note/main`) | `org.example.daybook.text/main { mime: "text/html", value }` |

This ADR does not delete `org.example.note` immediately; it retires once shell notes, slides and
the `daytxt_web` tests migrate. New code targets `org.example.daybook.text`.

### 7. Invite previews stay embedded

A prospective invitee holds no standing and has not synced the target drawer, so `InviteNotice`
(`tier`, `title`, `summary` on `org.example.daybook.invite`) stays embedded in the invite document.
`issueInvite` takes just the explicit fields. The stored tier is derived for older readers, not a choice
for applications. An omitted `notice.title` stays absent even when a summary is supplied.
In particular, the issuer's ability to read a members-only title is not consent to publish it to anyone
with the link. Link previews can read an explicitly supplied title without touching the target drawer.

## Verification chain (when implemented)

Per `lexicon-authoring`, `TextDatum` must pass all four gates:

1. **Declaration:** `Declaration::of::<TextDatum>()` succeeds.
2. **Publication:** registered in `big_cabinet_core::UNIVERSE` and emitted to
   `src/big_cabinet_core/schemas/lexicons/org.example.daybook.text.json` and
   `src/big_cabinet_core/schemas/sidecars/org.example.daybook.text.schema.json` (with
   `"x-automerge": "text"` on `value`).
3. **Admission:** `Bundle::validate_lexicon` accepts it with all other node lexicons carried.
4. **Codec round-trip:** unknown fields and unknown `mime` strings decode, survive Automerge
   reconciliation, and re-encode byte-identically; concurrent text splices merge without loss.

## Consequences

- Drawer lists, document lists and profiles can render human titles and descriptions from one shared
  datum.
- Editors target any text item whose `mime` they advertise, across drawers, documents, profiles and
  shell notes. Unknown mimes degrade to plain source display.
- Rich text later is a new `mime` value (or a successor datum); the `description` slot convention is
  unchanged, so existing descriptions upgrade in place.
- Drawer titles and descriptions on the descriptor doc are relay-readable. Callers that need
  member-only ones must wait until they can be placed on the `Sensitive` document.
- `org.example.note` remains only until its shell/test callers migrate.
