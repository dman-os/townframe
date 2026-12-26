---
status: accepted
date: 2026-12-21
alias: FDR 010
related: [shell-grammar, drawers-as-document-collections, the-navigation-rack, tiles-primitive, portable-queries-and-coverage, content-driven-composition]
---

# Browsing and composing in the default Daytxt shell

**Status:** Accepted, 2026-12-21. This is the experience we want, not a report of what ships.

Extends [FDR 006, shell grammar](2026-11-05-shell-grammar.md) and [FDR 001, drawers](2026-09-23-drawers-as-document-collections.md).
The [navigation rack](../adrs/2026-11-25-the-navigation-rack.md) and [tiles](2026-10-23-tiles-primitive.md) are useful to this
shell, not requirements on every shell. See [portable queries](../adrs/2026-12-21-portable-queries-and-coverage.md)
and [composition](../adrs/2026-12-21-content-driven-composition.md) for the contracts underneath it.

## Context

Today I need to know which application manages my drawers and how a viewer picks its document. But
someone sending me a link may intend a particular experience, while I want to inspect the source or
browse related work. The default shell should let me move between those uses without losing the
subject, borrowing the sender's permissions or downloading a whole drawer to see what's inside.

For example, I follow a presentation link. Before editing I can tell whether this is a bundled example
or a saved note, which document I would change, which drawer I came through, who else might read it
and what is rendering it. I can read the note without Slides. I can change the way I browse that drawer
without changing it for everyone. None of this requires knowing which experiment in Lab manages drawers.

A drawer of photos should open just as naturally as a presentation. It should not have to look like a
file manager. Nor should the gallery be the only way to get at my photographs.

## Three ways into a drawer

- **Open** follows a chosen entry point, if any: a shared review, an album, a collection of notes.
  An author may recommend an experience; the reader can override or decline it. With no entry point,
  browse. If an entry point is still arriving, ambiguous or unsupported, say so and offer Browse now.
- **Browse** presents useful selections. Start with defaults I can change: all listed documents, notes,
  eventually files by Dpath, recent photos, etc. A drawer may offer its own selections. A list is not
  restricted to things that have paths, Bodies, titles or installed viewers. A path is a way of finding
  something, not its identity. A conversation can be a useful result where its delivery receipts aren't.
- **Inspect** exposes the underlying listing and accessible records even if a custom experience omits
  them. Distinguish a listed document whose contents haven't arrived from an empty document. This is
  not a promise to discover every document reachable through some other grant.

These are intents, not necessarily three controls. The generic listing is a built-in way to browse and
inspect. Hiding an item in a presentation, delisting it from a drawer, deleting it and revoking access
are different operations. No filter changes the drawer's membership or access policy.

## Navigation without tying an address to a viewer

The default shell owns routing. A micro can offer destinations (e.g. Intxt's forge browser), request
navigation, expose a meaningful selection and contribute tools. A camera need not invent a backing
document. A page showing several documents must not silently pick one as the target of Share or Save.
Name the selected target or ask. When selection changes, update the surrounding details together.

| Intent | What survives reopening |
|---|---|
| Open a document directly | Its identity, not the first matching document, nor an arbitrary drawer's preferences. |
| Open it through a drawer | The same identity plus that use's explicit context; switching viewers does not copy it. |
| Follow a datum link | Its key, any pinned version and meaningful position. Never substitute current content for a missing pin. |
| Open an application destination | Its provider-defined destination, if still supported. An unavailable application is not a missing document. |
| Pin a collection | A reference to the definition and intended source binding, not today's result rows. |

**Copy document link** is independent of the viewer and grants nothing. **Copy link in context** can
also disclose which drawer I am using; make that explicit. Neither is **Invite**. If context is unavailable,
explain that and offer direct opening if separately permitted. Do not search other drawers for a substitute.
Keep portable references distinct from this shell's web URLs and native launch syntax ([ADR 035](../adrs/2026-11-10-references-and-urls.md)).
Don't put credentials, personal query contents or invitation secrets in ordinary routes, history or pins.

Reload and Back/Forward restore meaningful destinations, not the widget tree. Preserve the list's position
when returning from details. Previewing another row can replace the current preview; following a link
makes a new visit. Back dismisses a temporary pane first; Forward doesn't resurrect it. Resizing doesn't
navigate. A presentation can change its own local state without creating a history entry per gesture.

## The first shell

- **Left: navigation.** Drawers, pinned destinations, recent history and applications. A document, a
  query and an application destination can sit alongside one another. Keep Settings reachable if a
  viewer fails. Retain the floating navigation rack when the sidebar is closed.
- **Center: content.** List and details side by side when space permits; on a phone details come over
  the list. A drawer can use the whole content area for its own experience. The shell still offers a
  way to inspect the underlying data and return to generic browsing.
- **Right: context.** Open from a consistently reachable top-corner control, including on details pages.
  Start with a tabbed sidebar on wide screens and a dismissible sheet on compact screens. Details,
  contents, people and application tools appear when relevant. Opening them keeps the work mounted;
  closing returns to the same selection, scroll position and draft. No gesture-only action. The
  ScrubStrip, other arrangements and additional tabs can come later.

Show enough identity without opening a pane to distinguish an example, a personal draft and shared
content. For a document show its title or stable fallback, kind, current drawer if any, and read-only or
unsaved state. Details can reveal ID, known drawer relationships, accessible datums and versions,
availability and the active provider. Don't imply the known drawers are exhaustive. A document can be
listed by several drawers; removing one path need not end access. A local save is not a sync receipt.

**Open with** changes presentation, not identity. The document's Body can suggest significant datums
and their order; an explicit datum link wins. An unknown datum can still have a key and version. Don't
rewrite unfamiliar content to fit a supported editor. The old [Kotlin editor](../../src/daybook_compose/composeApp/src/commonMain/kotlin/org/example/daybook/ui/editor/EditorSessionController.kt)
separated Body order from display hints; keep that separation, not a global table that assigns one
application to every kind. A specialist can contribute just a preview, like a PDF preview in a file browser.

## Make a useful default into my own view

I open **Notes in this drawer**, change its criteria and switch from a list to tiles. This changes my
current experience immediately, even if I'm only a reader. It doesn't change what I can read.

| Action | Effect |
|---|---|
| Reset | Discard my changes and reapply the original definition. |
| Save a copy | Pick a writable destination, defaulting to my personal collection when available. Save definitions, not results. |
| Save changes | Name the shared target and affected definitions; require current write access. No silent overwrite of a changed source. |
| Pin | Keep a link. If I want unsaved changes to persist, offer to save a copy first. |

When copying a relative query, ask whether it should still refer to **this specific drawer** or run
in its new context. Show the effective scope before saving. Don't silently expand it to all my drawers.
If I cannot save, keep my draft. A recipient can customize a shared view without editing its source.

The goal is that my saved definitions, pins and preferences follow me across my twins through ordinary
synchronized documents. Navigation stacks, open panes, unsaved edits, current selection, caches and
running guests are local. Missing software on one device must not rewrite my definition. Re-evaluate
access and local availability there; portable does not imply identical results or identical geometry.

## People and sharing

The built-in shell is trusted to act for me in its own browsing, consent and management UI. It is not a
service that will execute an arbitrary guest's request with my privileges. Keep the drawer name, my role
and the action's scope visible in trusted chrome. Show my drawer standing separately from an application's
permission to use it. Replacing a content panel does not replace the trusted controls.

1. List, create and open drawers. Distinguish my default drawer, drawers I've joined and access I've lost.
2. From People, issue a **read** or **edit** invitation (default read). Make it clear that the invite is
   for the drawer, not just the open document. Preview the invitation, request admission and show pending.
3. Review requests, admit or decline, close an invitation and remove an admitted member. Closing an invite
   stops new use; it does not remove people already admitted. Confirm the effect, not just a dispatched click.
4. Show what we know. [Today's invite records](../../src/big_cabinet_core/drawer/service/invites.rs) give
   requests and admissions per invite, not a complete live roster. Label them accordingly. A supplied name
   is not verified identity. Consume Nodules' identity and roster work when available; don't invent it.
5. Surface loss of access and allow dismissal. Don't promise erasure of previously delivered data or loss
   of access through independent grants. Keep raw invite links out of traces and ordinary link handling.

## Thursday cut: prove the connections, not the whole model

On the touch-first web shell and the local Blitz presenter, test these in order. Use existing invitations
and installed providers. Record any difference between hosts rather than treating web evidence as native.

1. Start with independent nodes. Create a drawer and note, invite a reader, approve the request, verify a
   write is denied. Exercise an editor invitation, rejection and removal separately. Check subsequent access
   on a new edit. No pre-grants on the audience path. Keep hosted transport evidence separate from local tests.
2. Open a specific note from a generic listing, switch between its source and Slides, inspect the drawer
   and return without losing the selection. A second HTML note must not change which document opens.
   Reload a link with and without access. Keep the bundled presentation usable with no shared deck.
3. Use one real query datum and a separate presentation referencing it. Change a default, save a personal
   variation, reopen and change the display without changing the query. Verify exclusion of a second drawer
   and honest partial results. Pin and revisit if time permits. A full query editor is not required.

Protect Wednesday for visual work and rehearsal. Do not gate this cut on a Pegboard implementation, a new
invitation protocol, cross-twin preference sync, remote indexes, a rendering IR or contextual code loading.
The FDR is not a commitment to the name of a routing primitive or to this shell's UI in other hosts.
