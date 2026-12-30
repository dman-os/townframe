# Replace the Cabinet application protocol

**Goal:** an application can organize collaborative documents and compose delegated operations without knowing how a drawer is stored, who synchronizes it, or what a Daytxt user usually does. This replaces the **whole** unstable application surface, not just the listing backend. The [roster plan](2026-12-30-automerge-rosters.md) owns convergence, physical layout and deployed data. The [application rules](../../../src/big_cabinet/README.md) apply to both. This is work to do, not a description of what ships.

## Contract to design against

A caller binds an actor and a grant once, then names resources. A document has one ID across drawers. A drawer has one ID across layouts. A drawer-local member ID survives role, implementation key and profile changes. It isn't a DID. Use independent opaque invite, bid and grant IDs. An ID selects a resource, **never** authority. Never silently change actor, borrow another guest's authority or publish identifying information.

For example, an app should be able to do the following with one scoped client (illustrative names, not a second API):

```text
members.list({drawer})                              → {you, members, permitted}
docs.describeAccess({drawer, doc})                  → {inclusion, contributions, effective, evidence}
docs.readDatums({target: {drawer, metadata: public}, keys})
docs.writeDatums({target: {drawer, metadata: public}, expected, set, remove}) → receipt
docs.pollDatums({query: inDrawer(drawer), cursor, limit, hold})
```

A drawer in a query selects **where to look**. It does not select a more privileged actor or cap independently held authority. Garden contributes Read for a photo. Carol can edit Garden-owned notes; that doesn't grant Edit on the photo. If the same actor has an independent Family Edit grant within the invocation scope she can edit the photo even when browsing Garden. A Garden-only guest cannot. Neither answer should reveal hidden paths. Missing bytes, stale evidence, unsupported interpretation, invalid proof and denial are distinct. Check live authority again at mutation time.

## Disposition of the baseline

Inventory at `08d62adbf`: [49 methods](../../../src/big_cabinet_core/public.md#methods). A retained verb keeps its useful operation, **not** its old envelope. Paths below are relative to `src/`. Replace each vertical slice in place including clients and errors. No parallel compatibility façade. Compatibility for persisted datums, offline links and peer sessions is a different obligation.

| Current family and methods | Destination and reason |
|---|---|
| authority: `openActor`, `resolveActor`, `resolveAuthority` | Trusted host binds the invocation. Application sees the acting subject and permitted actions, not signer resolution or global authority. |
| authority: `mintCapability`, `attenuateCapability`, `inspectCapability`, `retractCapability`, `observeCapability` | One authority administration service. A grant being administered is a legitimate operand, not the credential exercising the operation. Keep revocation and attenuation observable. |
| authority: `signDatumClaim` | Keep scoped claim signing where independently needed; ordinary writes sign through the write pipeline, never an unrestricted signing oracle. |
| docs: `mintDocCapability`; drawers: `mintHostCapability` | Move to authority issuance. Separate discovery, creation, acting for a person and administration; no omnibus drawer steward for guests. |
| docs: `createDoc`, `branchDoc`, `mergeDoc` | Document lifecycle with explicit placement intent, guards and local receipts. Preserve branch history and distinguish a new ID from entering an existing one. |
| docs: `readDatums`, `writeDatums` | One generic path over logical targets: document, audience-specific drawer metadata, roster and participant-controlled data. Preserve schema admission, revision guards, provenance and explicit deletion. |
| docs: `listDatums`, `pollDatums`, `queryDatumRefs` | One query vocabulary and committed projection. Typed drawer predicates, cursor/limit/hold long polling; no drawer cast to document ID or caller-driven indexing. |
| docs: `getDocAvailability`, `observeDocAvailability` | Separate availability from permission and membership. Make changes consumable over unary transports; internal subscriptions are not XRPC routes. |
| docs: `inspectDatumClaims`, `unsafeInspectDatum` | Evidence on the permitted datum; move unsafe/raw inspection to privileged diagnostics outside ordinary dispatch. |
| drawers: `createDrawer`, `listDrawers`, `describeDrawer`, `defaultDrawer`, `dismissDrawer` | Create and describe collections by ID. Placement default and dismissal belong to local selection/follow state, not shared metadata or removal of another member. |
| drawers: `changeText`, `addInventory` | Delete the text RPC. Use generic datum edits. Move inventory provisioning to the general metadata facility where it needs document founding and grants, **not** a new setter per datum. |
| drawers: `putDoc`, `changeListing`, `changeLinks` | Entry edits for document/child inclusion. Separate grant/withdrawal and link authority; typed commands only where they coordinate effects or enforce moderation. |
| drawers: `listMembers`, `changeMembers`, `prepareAdmission` | Membership service: list including `you`, admit, set role, remove by member ID. No public preparation exchange. Hide first-contact proof, cards and role rotation. |
| drawers.invites: `issueInvite`, `openInvite`, `submitInviteBid`, `listInvites`, `listSubmittedBids`, `manageInvite` | Independent invitation service: issue, inspect, bid, list incoming/outgoing, decide by bid ID, withdraw, close. No intermediate document handles. |
| drawers.profiles: `describeProfile`, `changeProfile`, `fetchProfile`, `presentProfile` | Remove singleton and boolean selection. Identities list/create/resolve; profiles list/create/resolve by identity and profile ID. Edit admitted data generically. Select or clear an explicit `DrawerProfile` separately. |
| anchoring: `requestAnchoring`, `completeAnchoring`, `discoverHostedDevices` | Keep peer negotiation off application dispatch. Expose hosting intent, status and permitted evidence via the node, not connection recipes. |

## Parallel implementation tracks and gates

### A. Invocation and vocabulary — start before reader cutover

- [ ] Trace a read, write and delegation from direct client, IRPC, HTTP, micro and nodule. In `big_dispatch_router/service.rs`, `clay_node/egress.rs`, `big_nodule_exec/egress.rs` distinguish transport authentication from domain grant selection. Today's dispatch bearer does **not** replace a domain grant. Bind an attenuated grant to a trusted invocation context; don't simply drop the checks. Remove business `capability` fields and query/JSON rewriting. Keep references for delegation, not for identifying a drawer. Test revoked/expired grants, mismatched signer, replay across guests, narrowed scope and direct/HTTP parity. Compare the same application request in each transport.
- [ ] Replace public `DrawerRef` pairs throughout `big_cabinet_core/{drawer,invite,anchoring,doc_ticket}` and node operations. Resolve internally with verified discovery even at first contact. Preserve old stored links privately; never solicit a descriptor, even as a hint. Replace `PrincipalKey = GroupKey`, `offeredGroup`, `inviteRealm`, raw creator/decider keys and manager/relay plumbing with scoped IDs and permitted attribution. Wrong drawer or reused ID must fail without disclosing a hidden resource.
- [x] Remove implementation diagnostics from drawer failures (#756). Permission checks distinguish denial from unavailable evidence. Local startup still reports the underlying error. The rest of the protocol, including document failures, still needs the same review.
- [ ] `big_dispatch_core/node.rs`, `big_node_core/{info,anchoring}.rs`, web node views, CLI and errors: remove realm tables, backend connection scopes, group/proxy names, certificate details, raw transport/repository errors. Keep peer diagnostics separate. Ensure list and describe agree on local default after joining someone else's default and upgrading a dual system/default installation.
- [x] `method_lexicon/tests.rs::cabinet_application_boundary` walks reachable built-in request, result (including subscription messages) and error schemas, not the stored datum catalogue. Check generated error vocabulary and snapshot suspect field paths, including repeated uses behind nested references. Review the differences as each slice lands: identifiers for administered grants are legitimate operands, duplicated caller credentials are not. This is a migration inventory, not protection against a leak under a different name.
- [ ] Remove the recorded leaks and add examples for a non-Daytxt app. Decide how to select a second simultaneous membership for one drawer before allowing it; never infer from a profile.

### B. Generic data, placement and observation — in parallel with A and roster founding

- [ ] In `big_cabinet_core/doc/`, `big_cabinet/doc/` and `keyline_drawers/titles.rs`, resolve logical metadata targets internally. Authorize by audience **and** slot; arbitrary guest writes must not mutate the directory or manager-only records. Preserve owner-only text edits, public versus member-only placement, independent field provenance, MIME, omitted versus removed fields and unknown data. Never silently rewrite one audience while editing another. Verify title invalidation after generic writes, remote updates, restart and a stale expected revision. Delete `changeText` and migrate callers together.
- [ ] Apply the same access evaluator to `docs.describeAccess` and actual operations in `keyline_drawers/{access,placement,host}.rs`. Return lightweight effective actions on list results. Explain one `{drawer, doc}` on demand: owned/supplied, added by, each visible contribution and ceiling, what can be withdrawn and effective actions. Not a full ACL or a second authorization system. Preserve historical attribution when names change. Test Garden/Family above, independent withdrawal, denied actor, unavailable bytes, lapsed supply and no accidental authority via the system drawer.
- [ ] Make entries, explicit Read/Edit grants and withdrawals independently usable. A composed operation must check source authority and destination curation; return the particular grant ID. One signer: atomic plan. Separate signers: durable resumable stages, partial receipt and idempotent retry. Test crash between grant and entry, no elevation, no sibling access, unchanged document ID and delisting without revocation. No foundational `Share` object or promise of unlinkability.
- [ ] **Blocked on roster §§2–4:** switch placement, queries, search, poll, host, follow and inventory together. Exercise direct application edits independent of the drawer service. One owner per cursor. Wait for a specific receipt when needed; never run `catch_up()` in a request. Keep authoritative writes, projected visibility and remote delivery distinct.

### C. Invitations and identity — independent services, not drawer features

- [x] Omission never publishes a title, including summary-only notices (#746).
- [x] Replace notice tiers with explicit fields. Keep the tier inside persisted records for old readers. Return a preview rather than routing, commitment and custody data. Both CLI and Daytxt support summary without title (#753).
- [x] Remove `inviteDoc` from issue, open and list replies (#762). Compare the invitation ID and explicit notice instead. Preserve the stored record and encoded link for delivery; the logical ID is still called `inviteDrawer`.
- [x] Remove `bidDoc` from submission, pending and decided replies. Delivery still looks up the document in the private attempt record. Bid identifiers and attribution remain in A.
- [x] Limit pending interests to 32 unambiguous pairs per link, separate approved delivery and release rejected pairs on observed decisions (#754). This does not limit certificate enumeration.
- [ ] Accept admitted application datums for invitations and bids. Bind admission only after proof verification, budget pre-admission interests before fetching, reject ambiguous bidders and release on closure. Test withdrawal, explicit rejection delivered to bidder, offline collection, expiry and restart. Issued, submitted, decided and collected are different receipts.
- [ ] **Depends on roster §5 for publication, not for resolver work:** replace manager-created placeholders with a participant-controlled document. Keep drawer admission possible without a DID, name or profile. Separate invite mechanics from identity interpretation in `big_cabinet`, split crates only where dependencies justify it. Never distribute a reader signing key as a profile fetch credential. Test read-only participants, wrong bindings and two devices using one identity.
- [x] Supersede the singleton ADR with the [identity-first proposal](../../adrs/2026-12-30-identities-and-optional-profiles.md) (#752). The implementation is still singleton.
- [ ] Migrate existing data without publishing it. Independently verify identity control, profile endorsement and membership binding. Support multiple DIDs and zero to many profiles per DID; profiles sharing a DID are linkable. Test `did:key`, atproto DID resolution, external read-only profiles, concurrent creates and guarded edits. No implicit default profile on founding, bid or join. Explicit per-drawer choices: none, stated name, identity alone or identity plus selected profile. Changing or withdrawing affects neither membership nor authority. Distinguish unsupported, stale, unavailable and invalid evidence; re-evaluate after fetch.

### D. Delete the old surface at each cut

- [ ] Switch `method_core::methods!` declarations, `big_cabinet/{authority,doc,keyline_drawers/host_service}.rs` handlers, `big_node_core/lib.rs` registration, `method_lexicon/lib.rs` builtins and `big_cabinet_core/contract.rs` together. Split handlers by related operation. Remove obsolete NSIDs, generated files and guest-only DTO copies. Audit manifests and handwritten `big_ndk_ts/src/operation.ts`, `big_ndk/cx.rs`, `micro_lab/drawers/wire.rs`, `micro_intxt/protocol.rs`, `micro_slides/deck.rs`, `clay_{node,cabinet}`, blobs, cartridges, nodules and Intxt. Test typed clients and round trips, not just Rust compilation.
- [x] Use explicit role permissions for Daytxt management and watches instead of successful invite loading. Match creation replies by request generation. Key note drafts and save settlement by `(drawer, doc, datum)` and ignore old editor events (#755).
- [ ] Finish migrating `day_cli/cmds/` and `daytxt_core/browser/{session,people,state,document}.rs`. Use the bound actor and scope in the editing context once selectable. Never fall back to Settings for drawer identity. Regenerate CLI reference and examples.
- [ ] Review the combined tip inside `nix develop`: `cargo x guardrails wire --bless` (crate-local schemas), `cargo x guardrails api --package <changed-crate> --bless`, inspect generated diffs, `cargo x guardrails wire`, `cargo x guardrails api --all --check`, `cargo x guardrails lint`, Clippy on affected packages. Batch `cargo nextest run -p big_cabinet_core -p big_cabinet -p big_dispatch -p day_cli` and affected Hive, node and guest tests with [guest prerequisites](../../../src/AGENTS.md). Run `x/check-daytxt.ts -p clay_node -p clay_cabinet -p daytxt_core` and the roster plan's two-node relay scenario. Record exact results and gaps, not just contract generation.

Keep the [ledger](../../scratch/nodule-runtime-ledger.md) follow-ups visible: node-wide dialer unless required here, offline delivery, shared-reader isolation, hosting renewals, freshness, blob `self` references across branches. Default-drawer protection, sensitivity/information flow and multi-anchor ticket routing are deferred. None is a reason to carry a bad application contract forward.
