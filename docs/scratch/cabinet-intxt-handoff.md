# Handoff: Cabinet's new API, and what it needs from the authority redesign

Status: for the Intxt lane. What Cabinet does now, what we need you to decide, and what is yours to change.
Owner: nodules lane
Updated: 2027-01-02
Scope: the stack from `stack/fp-131-founding-audiences` to `stack/fp-149-cabinet-handoff`. It is a draft stack, not merged.

Build on `stack/fp-149-cabinet-handoff`. The API is meant to hold still from here, except where your answers below
change it. There are no compatibility shims and no conversion of stored data: start from fresh state.

## What we need from you

Questions 1 to 3 can change our API, so answer those first.

1. **Does a grant say which member of a drawer the caller is?** Today it does not. `listMembers` returns `you` from the
   node's own seat in the drawer, whoever is asking. We want `you` to come from the request's grant, so that one node
   can hold two memberships of a drawer. That needs a `MemberId` in the grant, or a way to get from one to the other.
2. **How does a caller that holds only a drawer get to the drawer's own documents?** A drawer grant reads what the
   drawer lists, and its descriptor. It does not reach the other documents in `describeDrawer`'s `docs`: a docs grant
   has to name each one, and a caller whose grant is narrower cannot mint that for itself. So a guest with Read on a
   drawer can't read its member records. We think Read on a drawer should cover `memberDocs` and `cipherMeta`. Should
   the authority service express that, or should Cabinet imply it?
3. **Do two scopes stay?** `HostScope` (drawers) and `DocScope` (documents) are minted apart, by `mintHostCapability`
   and `mintDocCapability`. One app that lists a drawer and reads a document in it needs both. We planned to merge them
   into one issuer. If you are doing that, tell us the shape and we will take it.
4. **What do you need from us to check a grant?** We can answer, for a drawer or a document, what this node's seat may
   do now. Say if you need more than drawer, document and access level.
5. **Are you changing invites?** Our cleanup of them isn't done: invites and bids as ordinary datums, and no
   `offeredGroup` or `inviteRealm` in replies. Say whether you want it, or we will do it after you land.

## What Cabinet does now

- **A drawer has one id:** its descriptor document's. `DrawerRef` is gone. `DrawerId::doc()` gives the document.
- **Automerge rosters say what a drawer contains. Keyline says who may open it.** Listing a document grants nothing,
  and removing it revokes nothing.
- **Contents:** `listEntries` (which also waits for changes), `addEntry`, `removeEntry`, `shareDoc`, `unshare`,
  `describeAccess`. They replace `putDoc`, `changeListing`, `changeLinks`, and `DrawerView::docs`.
- **Members:** `listMembers`, `setRole`, `removeMember`, `resolveMemberDoc`. They replace `changeMembers` and
  `prepareAdmission`.
- **Documents:** `createDoc` and `branchDoc` take a drawer and list the new document in it. `readDatums` and
  `writeDatums` take real document ids, the drawer's own documents included. `changeText` is gone: a title is a datum.
- **`describeDrawer` names the drawer's own documents** under `docs`: `descriptor`, `cipherMeta`, `roster`,
  `memberDocs`, `managerMeta`.
- **An entry says who added it** (`addedBy`), when the device that signed it belongs to exactly one member.
- **Cabinet no longer interprets profiles or identities.** Each member controls a document of its own, and a bid can
  carry it. `describeProfile`, `changeProfile`, `fetchProfile` and `presentProfile` are gone.

The exact types are in [`public.md`](../../src/big_cabinet_core/public.md) and the
[published schemas](../../src/big_cabinet_core/schemas). The rules behind them are in the
[protocol plan](../superpowers/plans/2026-12-30-cabinet-protocol.md).

### Where the caller's grant goes

The grant belongs in the request's envelope (`Authorization`), not its body. **That is only partly done.**

| The grant is | Methods |
| --- | --- |
| In the envelope only | `readDatums`, `writeDatums`, `createDoc`, `branchDoc`, `listEntries`, `addEntry`, `removeEntry`, `shareDoc`, `unshare`, `describeAccess`, `setRole`, `removeMember` |
| Still a `capability` in the body | `createDrawer`, `listDrawers`, `describeDrawer`, `defaultDrawer`, `dismissDrawer`, `listMembers`, `resolveMemberDoc`, `addInventory`, `listDatums`, `pollDatums`, `queryDatumRefs`, `mergeDoc`, `getDocAvailability`, `observeDocAvailability`, `inspectDatumClaims`, `unsafeInspectDatum`, both mint methods, and all six invite methods |

We left the second row alone because you are replacing what it carries. Design for the envelope everywhere. A
`capability` stays in a body only when the grant is what the call is about, as when one is narrowed or retracted.
[This snapshot](../../src/method_lexicon/snapshots/method_lexicon__tests__cabinet_application_boundary.snap) lists
every such field that is left.

## What is yours

- **The authority service.** In Cabinet that is `Caller` and `DrawersService::{caller, mint}` in
  [`host_service.rs`](../../src/big_cabinet/keyline_drawers/host_service.rs), `HostScope` and `DocScope`, and
  [`authority.rs`](../../src/big_cabinet/authority.rs). We won't touch these until you land.
- **Profiles and identities.** [`profile.rs`](../../src/big_cabinet_core/profile.rs) is still in `big_cabinet_core`,
  but Cabinet only registers its datum types ([`universe.rs`](../../src/big_cabinet_core/universe.rs)). Move it to `intxt_core`. An attestation can only name the slot
  `profile/main` today, which rules out several profiles in one document. The planned `DrawerProfile`
  (`Name`, `Identity` or `Profile`) doesn't exist yet.
- **Moving the callers over**, once, to this API and your authority service together.

Three rules to keep whatever shape the authority takes:

- An id selects a thing. It never grants access to it.
- Access is checked again when a write happens, not only when the grant was made.
- "Refused" and "could not check" are different answers.

## What doesn't compile

On purpose: nothing outside Cabinet has been moved over. Seven crates fail, and the rest wait behind them, so expect
more errors once these build.

- **Fail now:** `intxt_core` (16 errors), `big_blobs` (15), `daytxt_views` (3), `clay_cabinet` (2), `big_nodule_exec`,
  `micro_intxt` and `micro_lab_manifest` (1 each).
- **Not reached yet:** `big_blobs_native`, `big_cartridges`, `big_ndk_testing`, `big_node_core`, `big_nodule`,
  `big_nodule_blobs`, `big_nodule_rt`, `big_nodule_wasm`, `clay_node`, `day_node`, `daytxt_core`, `daytxt_native`,
  `intxt_capture`, `intxt_nodule`, `micro_lab`, `micro_slides`, `micro_slides_manifest`.

`big_blobs`, `big_nodule` and `big_node_core` are part of the node, so **no node runs on this stack yet**. Test against
Cabinet's own tests until the callers move.

In your crates, the changes are:

| If you used | Now |
| --- | --- |
| `capability` in `ReadDatums`, `WriteDatums`, `CreateDoc` | Send the grant as the request's `Authorization` |
| `CreateDoc::placement`, a drawer as a string in `DocScope::create` | `CreateDoc::drawer` and `DocScope::create`, both `DrawerId` |
| `DrawerId::node()` | `DrawerId::doc()` |
| `DrawerView::docs`, `ListedDoc`, `EntryState` | `listEntries` |
| `ChangeListing` (in `intxt_nodule`'s tests) | `addEntry` and `removeEntry` |

## Tested

In `nix develop`, with `cargo nextest run`, over `big_automata`, `big_automata_sqlite`, `big_hive`, `big_hive_iroh`,
`big_cabinet` and `big_cabinet_core`: everything passes except `long_test_extended_seed_46`, `_56` and `_70`, which
[fail on `main` too](nodule-runtime-ledger.md). Clippy and `cargo x guardrails lint` are clean for these crates. No
running node has been tested, for the reason above.

## Not done, and not in your way

- Drawers still create ten role groups when they are made. Later ones will create them when needed.
- `removeMember` doesn't say which documents the member keeps through `shareDoc`. `describeAccess` does, one at a time.
- The rest of the [freshness record](../adrs/2026-12-29-document-freshness-and-last-full-sync.md).
- One identity connected from several devices at once, and the published reader keys that wait for it.
