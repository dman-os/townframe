# Public API of `big_cabinet_core`

Written by `cargo x guardrails api --package big_cabinet_core --bless`.

External crates in signatures: `automerge`, `autosurgeon`, `jiff`, `schemars`, `serde`, `serde_json`, `uuid`.

## Methods

```rust
// Errors: Denied, AuthorityUnavailable, CommandReused, CommandInFlight, NotListed, OperationUnavailable, SystemDrawer, UnknownDrawer, InvalidKey, NotAMember, InvalidDoc, InvalidInviteLink, InviteNotFound, InviteClosed, InviteExpired, DuplicateInviteBid, AmbiguousInviteBid, HostingUnavailable, SharedButNotAdded, InvalidRequest, Failed
procedure org.example.daybook.drawers.addEntry(AddEntry) -> Added; // unstable
procedure org.example.daybook.drawers.addInventory(AddInventory) -> AddedInventory; // unstable
procedure org.example.daybook.drawers.changeLinks(ChangeLinks) -> (); // unstable
procedure org.example.daybook.drawers.changeListing(ChangeListing) -> (); // unstable
procedure org.example.daybook.drawers.changeMembers(ChangeMembers) -> (); // unstable
procedure org.example.daybook.drawers.changeText(ChangeText) -> (); // unstable
procedure org.example.daybook.drawers.createDoc(CreateDoc) -> Created; // unstable
procedure org.example.daybook.drawers.createDrawer(CreateDrawer) -> DrawerHandle; // unstable
procedure org.example.daybook.drawers.defaultDrawer(DefaultDrawer) -> DrawerHandle; // unstable
query org.example.daybook.drawers.describeDrawer(capability?: String, drawer: String) -> DrawerMetadata; // unstable
procedure org.example.daybook.drawers.dismissDrawer(DismissDrawer) -> (); // unstable
procedure org.example.daybook.drawers.invites.issueInvite(IssueInvite) -> IssuedInvite; // unstable
query org.example.daybook.drawers.invites.listInvites(capability?: String, drawer: String) -> DrawerInvites; // unstable
query org.example.daybook.drawers.invites.listSubmittedBids(capability?: String) -> SubmittedBids; // unstable
procedure org.example.daybook.drawers.invites.manageInvite(ManageInvite) -> (); // unstable
procedure org.example.daybook.drawers.invites.openInvite(OpenInvite) -> OpenedInvite; // unstable
procedure org.example.daybook.drawers.invites.submitInviteBid(SubmitInviteBid) -> SubmittedInviteBid; // unstable
query org.example.daybook.drawers.listDrawers(capability?: String) -> DrawerViews; // unstable
query org.example.daybook.drawers.listEntries(after?: u64, drawer: String, holdMs?: u32, limit?: u32) -> EntryPage; // unstable
query org.example.daybook.drawers.listMembers(capability?: String, drawer: String) -> DrawerMembers; // unstable
procedure org.example.daybook.drawers.mintHostCapability(MintHostCapability) -> Capability; // unstable
procedure org.example.daybook.drawers.prepareAdmission(PrepareAdmission) -> PreparedAdmission; // unstable
procedure org.example.daybook.drawers.profiles.changeProfile(ChangeProfile) -> OwnProfile; // unstable
query org.example.daybook.drawers.profiles.describeProfile(capability?: String) -> DescribedProfile; // unstable
procedure org.example.daybook.drawers.profiles.fetchProfile(FetchProfile) -> FetchedProfile; // unstable
procedure org.example.daybook.drawers.profiles.presentProfile(PresentProfile) -> (); // unstable
procedure org.example.daybook.drawers.putDoc(PutDoc) -> AddedDoc; // unstable
procedure org.example.daybook.drawers.removeEntry(RemoveEntry) -> Removed; // unstable

// Errors: Denied, Capacity, Conflict, Terms, Unavailable
procedure org.example.daybook.anchoring.completeAnchoring(CompleteAnchoring) -> Outcome; // unstable
query org.example.daybook.anchoring.discoverHostedDevices(wait_ms?: u32) -> HostedDevices; // unstable
procedure org.example.daybook.anchoring.requestAnchoring(RequestAnchoring) -> Reservation; // unstable

// Errors: Denied, InvalidCommand, UnrelatedHistory, Authority, AuthorityUnavailable, Access, Repository, DocNotFound, UnknownHeads, InvalidDocId, CommandInFlight, CommandReused, UnknownSchema, SystemDatum, SetAndRemoved, InvalidValue, InvalidSlot, ValueTooLarge, Conflict, BaseNotAccepted, Pending, ResourceRefused, Unsupported, MalformedEvidence
procedure org.example.daybook.docs.branchDoc(BranchDoc) -> WriteReceipt; // unstable
procedure org.example.daybook.docs.createDoc(CreateDoc) -> WriteReceipt; // unstable
query org.example.daybook.docs.getDocAvailability(capability: String, docId: String) -> DocAvailability; // unstable
procedure org.example.daybook.docs.inspectDatumClaims(InspectDatumClaims) -> DatumClaimsInspection; // unstable
procedure org.example.daybook.docs.listDatums(ListDatums) -> DatumListing; // unstable
procedure org.example.daybook.docs.mergeDoc(MergeDoc) -> WriteReceipt; // unstable
procedure org.example.daybook.docs.mintDocCapability(MintDocCapability) -> Capability; // unstable
subscription org.example.daybook.docs.observeDocAvailability(capability: String, docId: String) -> stream DocAvailability; // unstable
procedure org.example.daybook.docs.pollDatums(PollDatums) -> DatumPage; // unstable
procedure org.example.daybook.docs.queryDatumRefs(QueryDatumRefs) -> QueriedDatumRefs; // unstable
procedure org.example.daybook.docs.readDatums(ReadDatums) -> DatumsRead; // unstable
procedure org.example.daybook.docs.unsafeInspectDatum(UnsafeInspectDatum) -> UnsafeDatumInspection; // unstable
procedure org.example.daybook.docs.writeDatums(WriteDatums) -> WriteReceipt; // unstable

// Errors: InvalidCapability, Unauthorized, Escalation, UnrecognizedActor, InvalidActorPath, ActorNotFound, StateCorrupt, Storage, Claim
procedure org.example.daybook.authority.attenuateCapability(AttenuateCapability) -> Capability; // unstable
query org.example.daybook.authority.inspectCapability(capability: String) -> Capability; // unstable
procedure org.example.daybook.authority.mintCapability(MintCapability) -> Capability; // unstable
subscription org.example.daybook.authority.observeCapability(capability: String) -> stream CapabilityChange; // unstable
procedure org.example.daybook.authority.openActor(OpenActor) -> OpenedActor; // unstable
query org.example.daybook.authority.resolveActor(actorId: String) -> Actor; // unstable
query org.example.daybook.authority.resolveAuthority(capability: String) -> ResolvedAuthority; // unstable
procedure org.example.daybook.authority.retractCapability(RetractCapability) -> (); // unstable
procedure org.example.daybook.authority.signDatumClaim(SignDatumClaim) -> SignedDatumClaim; // unstable

struct Actor {
    actorId: String,
    certificate: Bytes,
    parentActorId?: Option<String>,
    publicKey: String,
    url: String,
}

struct AddEntry {
    command: String,
    drawer: String,
    item: org.example.daybook.drawer.entries.docItem | org.example.daybook.drawer.entries.drawerItem | unknown,
    share: org.example.daybook.drawer.entries.noShare | org.example.daybook.drawer.entries.shareGrant | unknown,
}

struct AddInventory {
    capability: String,
    drawer: String,
    name: String,
}

struct Added {
    entry: Entry,
    share?: Option<String>,
}

struct AddedDoc {
    doc: String,
    kind: "owned" | "shared",
}

struct AddedInventory {
    doc: String,
}

struct At {
    at: "current" | "heads",
    heads?: Vec<String>,
}

struct AttenuateCapability {
    capability: String,
    rights: Rights,
    subject?: Option<String>,
}

struct BranchDoc {
    at: At,
    capability: String,
    command: String,
    docId: String,
    path: String,
    placement: String,
    stealth?: bool,
}

struct Capability {
    capabilityId: String,
    issuerId: String,
    object: String,
    rights: Rights,
    subject?: Option<String>,
}

struct CapabilityChange {
    status: "live" | "retracted",
}

struct ChangeLinks {
    capability: String,
    change: "enableManagedLinks" | "include" | "cut",
    drawer: String,
    level?: "read" | "edit",
    mode?: LinkMode,
    parent?: String,
}

struct ChangeListing {
    capability: String,
    change: "delist" | "dismissLapsed",
    doc?: String,
    drawer: String,
}

struct ChangeMembers {
    capability: String,
    change: "addMember" | "inviteProvisionally" | "removeMember" | "setRole" | "addCurator" | "removeCurator" | "addMemberManager" | "removeMemberManager" | "addRelay" | "removeRelay",
    drawer: String,
    level?: "read" | "edit",
    role?: ContentRole,
    who?: String,
}

struct ChangeProfile {
    capability?: Option<String>,
    description?: Option<String>,
    displayName?: Option<String>,
}

struct ChangeText {
    capability: String,
    description?: Option<String>,
    drawer: String,
    sensitive?: bool,
    title?: Option<String>,
}

type Cid = Vec<u8>;

struct CompleteAnchoring {
    id: [u8; 16],
    wait_ms?: u32,
}

type ContentRole = "memberRead" | "memberEdit" | "curator";

struct CreateDoc {
    capability: String,
    command: String,
    datums: unknown,
    placement: String,
}

struct CreateDoc {
    command: String,
    datums: unknown,
    drawer: String,
}

struct CreateDrawer {
    accepts?: Option<Vec<"owned" | "shared" | "reshared" | "included" | String>>,
    capability?: Option<String>,
    command: String,
}

struct Created {
    doc: String,
    heads: Vec<String>,
}

struct DatumClaim {
    actorUuid: String,
    chosenUuid: String,
    datumKey: String,
    operation: "Set" | "Remove",
    originDocument: String,
    predecessors?: Vec<Cid>,
    valueCid?: Option<Cid>,
}

struct DatumClaimEvidence {
    marker: String,
    result: SignatureEvidence,
}

struct DatumClaimsInspection {
    datumKey: String,
    docId: String,
    evidence: Vec<DatumClaimEvidence>,
    heads: Vec<String>,
    scope: "unsafeUnattributedSignatureEvidence",
}

struct DatumEvent {
    datum?: ObservedDatum,
    datumKey?: String,
    docId?: String,
    kind: "datum" | "leave",
    revision?: u64,
}

struct DatumListing {
    authors?: unknown,
    datums: unknown,
    heads: Vec<String>,
}

struct DatumPage {
    caughtUp: bool,
    events: Vec<DatumEvent>,
    through: u64,
}

struct DatumRefSelector {
    by: "origin" | "target",
    datumKey?: Option<String>,
    docId?: String,
}

struct DatumSelection {
    keys?: Vec<String>,
    selection: "all" | "of",
    tags?: Vec<String>,
}

struct DatumVersion {
    clock: u64,
    heads: Vec<String>,
}

struct DatumsRead {
    datums: unknown,
    heads: Vec<String>,
}

struct DefaultDrawer {
    capability?: Option<String>,
}

struct DescribedProfile {
    profile?: Option<OwnProfile>,
}

struct DismissDrawer {
    capability: String,
    drawer: String,
}

struct DocAvailability {
    docId: String,
    localUsability: "notObserved" | "noLocalContent" | "pendingMaterialization" | "usable",
    syncDemand: bool,
}

struct DocScope {
    create: Vec<String>,
    drawerSteward?: bool,
    drawers: unknown,
    read: unknown,
    write: unknown,
}

struct DrawerHandle {
    drawer: String,
}

struct DrawerInvites {
    invites: Vec<InviteView>,
}

struct DrawerMembers {
    drawer: String,
    members: Vec<MemberEntry>,
    you: String,
}

struct DrawerMetadata {
    accepts: Vec<"owned" | "shared" | "reshared" | "included" | String>,
    description?: Option<String>,
    drawer: String,
    inventories: Vec<InventoryMetadata>,
    managedLinks: bool,
    realmDefault: bool,
    system: bool,
    title?: Option<String>,
}

struct DrawerRef {
    descriptor: String,
    drawer: String,
}

struct DrawerView {
    docs: Vec<ListedDoc>,
    drawer: String,
    level?: "read" | "edit",
    permitted: Permitted,
    realmDefault: bool,
    standing: "owner" | "member" | "relay" | "lapsed",
    system: bool,
    title?: Option<String>,
}

struct DrawerViews {
    drawers: Vec<DrawerView>,
}

struct Entry {
    addedBy?: Option<String>,
    item: org.example.daybook.drawer.entries.docItem | org.example.daybook.drawer.entries.drawerItem | unknown,
    origin: "owned" | "shared",
    youCan: "none" | "read" | "edit",
}

struct EntryPage {
    caughtUp: bool,
    changes: Vec<org.example.daybook.drawer.entries.putChange | org.example.daybook.drawer.entries.goneChange | unknown>,
    complete: bool,
    through: u64,
}

struct EntryState {
    state: "listed" | "delisted" | "lapsed",
}

struct FetchProfile {
    capability?: Option<String>,
    drawer: String,
    proxy: String,
}

struct FetchedProfile {
    outcome: ProfileFetch,
}

struct HostScope {
    create: bool,
    drawerSteward?: bool,
    drawers: unknown,
}

struct HostedDevices {
    cards: Vec<String>,
}

struct InspectDatumClaims {
    capability: String,
    datumKey: String,
    docId: String,
    heads: Vec<String>,
}

struct InventoryMetadata {
    doc: String,
    name: String,
}

struct InviteAdmissionView {
    decidedAt?: Option<String>, // format datetime
    decidedBy?: Option<String>,
    displayName?: Option<String>,
    inviteRealm: String,
    offeredGroup: String,
    profileDoc?: Option<String>,
    status: "pending" | "admitted" | "rejected" | String,
}

struct InviteBidView {
    displayName?: Option<String>,
    identity?: Option<Identity>,
    inviteRealm: String,
    offeredGroup: String,
    verification: VerificationStatus,
}

struct InviteNotice {
    summary?: Option<String>,
    title?: Option<String>,
}

struct InvitePreview {
    expiresAt?: Option<String>, // format datetime
    kind: "drawerInvite" | "pairingInvite" | String,
    notice: InviteNotice,
    status: "open" | "closed" | String,
}

struct InviteView {
    admissions: Vec<InviteAdmissionView>,
    admittedCount: u64,
    createdAt: String, // format datetime
    createdBy: String,
    expiresAt?: Option<String>, // format datetime
    grantRole: "memberRead" | "memberEdit" | "curator" | "memberManager" | "relay" | String,
    inviteDrawer: String,
    kind: "drawerInvite" | "pairingInvite" | String,
    pendingBids: Vec<InviteBidView>,
    status: "open" | "closed" | "expired" | String,
}

struct IssueInvite {
    baseUrl?: Option<String>,
    capability?: Option<String>,
    drawer: String,
    expiresAt?: Option<String>, // format datetime
    grantRole: "memberRead" | "memberEdit" | "curator" | "memberManager" | "relay",
    host?: Option<NodeTicket>,
    notice: InviteNotice,
}

struct IssuedInvite {
    inviteDrawer: String,
    inviteLink: String,
    inviteUrl?: Option<String>,
}

struct Limits {
    bytes: u64,
    concurrent: u32,
    objects: u32,
}

type LinkMode = "personal" | "managed";

struct ListDatums {
    at: At,
    capability: String,
    docId: String,
    withAuthors?: bool,
}

struct ListedDoc {
    doc: String,
    kind: "owned" | "shared",
    state: EntryState,
}

struct ManageInvite {
    action: "admitBid" | "rejectBid" | "close",
    capability?: Option<String>,
    drawer: String,
    grantRole?: Option<"memberRead" | "memberEdit" | "curator" | "memberManager" | "relay">,
    inviteDrawer?: String,
    inviteRealm?: String,
}

struct MemberEntry {
    displayName?: Option<String>,
    identityDid?: Option<String>,
    identityRef?: Option<String>,
    profileRef?: Option<String>,
    proxy: String,
    removedAt?: Option<String>, // format datetime
    role: "memberRead" | "memberEdit" | "curator" | "memberManager" | "owner" | "relay" | String,
    standing: "owner" | "memberManager" | "curator" | "memberEdit" | "memberRead" | "relay" | "none",
    verification: VerificationStatus,
}

struct MergeDoc {
    at: At,
    capability: String,
    command?: Option<String>,
    drawer: String,
    sourceId: String,
    targetId: String,
}

struct MintCapability {
    dependencies: Vec<String>,
    issuer: String,
    object: String,
    parent?: Option<String>,
    rights: Rights,
    subject?: Option<String>,
}

struct MintDocCapability {
    capability?: Option<String>,
    rights: Rights,
    scope: DocScope,
    subject?: Option<String>,
}

struct MintHostCapability {
    capability?: Option<String>,
    rights: Rights,
    scope: HostScope,
    subject?: Option<String>,
}

struct ObservedDatum {
    docHeads?: Option<Vec<String>>,
    state: "present" | "removed",
    version?: DatumVersion,
}

struct OpenActor {
    parent: String,
    path: String,
    rights: Rights,
}

struct OpenInvite {
    capability?: Option<String>,
    inviteLink: String,
}

struct OpenedActor {
    actorId: String,
    capability: String,
    certificate: Bytes,
    parentActorId?: Option<String>,
    publicKey: String,
    url: String,
}

struct OpenedInvite {
    invite: InvitePreview,
    inviteDrawer: String,
}

type Outcome = unknown;

struct OwnProfile {
    description?: Option<String>,
    did: String,
    displayName?: Option<String>,
    doc: String,
}

struct Permitted {
    edit: bool,
    grant: Vec<"memberRead" | "memberEdit" | "curator" | "memberManager" | "relay">,
    publish: bool,
    remove: Vec<"memberRead" | "memberEdit" | "curator" | "memberManager" | "relay">,
}

struct PollDatums {
    after?: u64,
    capability: String,
    datums: DatumSelection,
    holdMs?: u32,
    limit?: u32,
    predicate: Predicate,
}

struct Predicate {
    atLeast?: "Relay" | "Read" | "Write" | "Admin",
    clause: "hasTag" | "hasKey" | "isDoc" | "inDrawer" | "hasReferenceTo" | "and" | "or" | "not",
    clauses?: Vec<Predicate>,
    docId?: String,
    drawerId?: String,
    inner?: Predicate,
    key?: String,
    tag?: String,
    targetDoc?: Option<String>,
    targetTag?: String,
    transitive?: bool,
}

struct PrepareAdmission {
    capability?: Option<String>,
    drawer: DrawerRef,
}

struct PreparedAdmission {
    card: String,
    group: String,
    proof: Vec<String>,
}

struct PresentProfile {
    capability?: Option<String>,
    drawer: String,
    present: PresentedAs,
}

struct PresentedAs {
    as: "ownProfile" | "stated" | "nobody",
    displayName?: String,
}

type ProfileFetch = "notPresented" | "held" | "invalid" | "noRoute" | "timedOut" | "unreachable";

struct PutDoc {
    capability: String,
    doc: String,
    drawer: String,
}

struct QueriedDatumRef {
    originDatumKey: String,
    originDocId: String,
    path: String,
    refHeads: Vec<String>,
    targetDatumKey: String,
    targetDocId: String,
}

struct QueriedDatumRefs {
    refs: Vec<QueriedDatumRef>,
}

struct QueryDatumRefs {
    capability: String,
    drawerId?: Option<String>,
    selector: DatumRefSelector,
}

struct ReadDatums {
    at: At,
    datums?: Option<Vec<String>>,
    docId: String,
    optimistic?: bool,
}

struct RemoveEntry {
    command: String,
    drawer: String,
    item: org.example.daybook.drawer.entries.docItem | org.example.daybook.drawer.entries.drawerItem | unknown,
}

struct Removed {
    drawerStillHas: "none" | "read" | "edit",
}

struct RequestAnchoring {
    expiresAtMs: i64,
    introducer: [u8; 32],
    limits: Limits,
    reference: DrawerRef,
    request: [u8; 16],
}

struct Reservation {
    deadline: i64,
    id: [u8; 16],
    offer?: Option<PreparedAdmission>,
    outcome: Outcome,
    terms: RequestAnchoring,
}

struct ResolvedAuthority {
    actor?: Option<Actor>,
    capability: Capability,
}

struct RetractCapability {
    capability: String,
    via: String,
}

type Rights = Vec<String>;

struct SignDatumClaim {
    claim: DatumClaim,
    via: String,
}

struct SignatureEvidence {
    evidence?: VerifiedSignatureEvidence,
    reason?: String,
    status: "verifiedSignature" | "pending" | "resourceRefused" | "unsupported" | "provenForgery",
}

struct SignedDatumClaim {
    actorPublicKey: String,
    claim: DatumClaim,
    signature: Bytes,
}

struct SubmitInviteBid {
    capability?: Option<String>,
    displayName?: Option<String>,
    identity?: Option<Identity>,
    inviteLink: String,
    presentProfile?: bool,
}

struct SubmittedBidView {
    drawer?: String,
    expiresAt?: Option<String>, // format datetime
    inviteDrawer: String,
    notice: InviteNotice,
    offeredGroup: String,
    state: "waiting" | "expired" | "joined" | "alreadyHeld" | "invalid",
    submittedAt: String, // format datetime
}

struct SubmittedBids {
    bids: Vec<SubmittedBidView>,
}

struct SubmittedInviteBid {
    inviteDrawer: String,
    inviteRealm: String,
    offeredGroup: String,
}

struct UnsafeDatumInspection {
    claims: DatumClaimsInspection,
    nativeValue?: Option<Bytes>,
    schemaKnown: bool,
}

struct UnsafeInspectDatum {
    capability: String,
    datumKey: String,
    docId: String,
    heads: Vec<String>,
}

type VerificationStatus = "verified" | "profileOnly" | "claimed" | "invalid" | "unavailable" | "notPresented";

struct VerifiedSignatureEvidence {
    actorPublicKey: String,
    automergeActor: Bytes,
    claim: DatumClaim,
    introductionHash: String,
    introductionMarker: String,
    parents: Vec<String>,
    resultingHeads: Vec<String>,
    signature: Bytes,
}

struct WriteDatums {
    command?: Option<String>,
    docId: String,
    drawer: String,
    mode: WriteMode,
    remove?: Vec<String>,
    set?: unknown,
}

struct WriteMode {
    datums?: unknown,
    heads?: Vec<String>,
    mode: "ifDocUnchanged" | "ifDatumsUnchanged" | "atHeads" | "atCurrent",
}

struct WriteReceipt {
    docId: String,
    heads: Vec<String>,
}
```

## Datums

```rust
// org.example.daybook.anchorOffer, unstable
struct AnchorOffer {
    accepts: "anyone" | String,
    contact: Option<org.example.daybook.defs#datumRef>,
    limits: { bytes: u64, concurrent: u32, objects: u32 },
    nodes: Vec<org.example.daybook.defs#datumRef>,
}

// org.example.daybook.anchorship, unstable
struct Anchorship {
    contact: Option<org.example.daybook.defs#datumRef>,
    counterparty: GroupKey,
    deviceCard?: Option<String>,
    drawer: DrawerRef,
    expiresAt: String, // format datetime
    introducer: GroupKey,
    limits: { bytes: u64, concurrent: u32, objects: u32 },
    member?: Option<GroupKey>,
    nodes: Vec<org.example.daybook.defs#datumRef>,
    requestedAt: String, // format datetime
    side: "requester" | "host" | String,
    status: "requested" | "active" | "ended" | String,
}

// org.example.daybook.branch, unstable
struct BranchPath {
    from?: org.example.daybook.defs#datumPin,
    path: String,
}

// org.example.daybook.contact, unstable
struct Contact {
    identities: Vec<org.example.daybook.defs#datumRef>,
    nodes: Vec<org.example.daybook.defs#datumRef>,
    petname: String,
}

// org.example.daybook.defs, unstable
type datumLocation = String; // format uri
struct datumPin {
    heads?: Vec<String>, // minLength 1
    ref: datumLocation,
}
type datumRef = String; // format uri

// org.example.daybook.dmeta, unstable
struct Dmeta {
    actors?: Map<String, ActorMetadata>, // key ^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$
    createdAt: String, // format datetime
    datums?: Map<String, DatumMetadata>,
    docUuids?: Map<String, String>, // key ^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$
}

// org.example.daybook.docTicket, unstable
struct DocTicket {
    access: org.example.daybook.docTicket.prekeyBundle | unknown,
    descriptor?: Option<String>,
    doc: ObjKey,
    drawer: String,
    via: Vec<org.example.daybook.defs#datumRef>,
}

// org.example.daybook.docTicket.prekeyBundle, unstable
struct PrekeyBundleAccess {
    bundle: String,
}

// org.example.daybook.dpath, unstable
struct DpathClaim {
    targets?: Option<Vec<org.example.daybook.defs#datumPin>>,
}

// org.example.daybook.drawer.anchor, unstable
struct DrawerAnchor {
    drawer: GroupKey,
    expiresAt: String, // format datetime
    member: GroupKey,
    nodes: Vec<org.example.daybook.defs#datumRef>,
}

// org.example.daybook.drawer.childEntry, unstable
struct DrawerChildEntry {
    empty?: Option<bool>,
    removals?: Map<String, String>, // each format date-time
}

// org.example.daybook.drawer.descriptor, unstable
struct DrawerDescriptor {
    accepts: Vec<"owned" | "shared" | "reshared" | "included" | String>,
    drawer: String,
    inventories?: Vec<InventoryEntry>,
    managerMeta: String,
    memberList: String,
    realmDefault?: bool,
    roles: Vec<RoleEntry>,
    roster?: Option<String>,
    sensitiveMeta?: Option<String>,
}

// org.example.daybook.drawer.docEntry, unstable
struct DrawerDocEntry {
    empty?: Option<bool>,
    removals?: Map<String, String>, // each format date-time
}

// org.example.daybook.drawer.entries.docItem, unstable
struct DocItem {
    doc: ObjKey,
}

// org.example.daybook.drawer.entries.drawerItem, unstable
struct DrawerItem {
    drawer: DrawerId,
}

// org.example.daybook.drawer.entries.goneChange, unstable
struct GoneChange {
    item: org.example.daybook.drawer.entries.docItem | org.example.daybook.drawer.entries.drawerItem | unknown,
}

// org.example.daybook.drawer.entries.noShare, unstable
struct NoShare {
    empty?: Option<bool>,
}

// org.example.daybook.drawer.entries.putChange, unstable
struct PutChange {
    entry: Entry,
}

// org.example.daybook.drawer.entries.shareGrant, unstable
struct ShareGrant {
    level: Level,
    through: DrawerId,
}

// org.example.daybook.drawer, unstable
struct Drawer {
    layout: org.example.daybook.drawer.selfDoc | org.example.daybook.drawer.singleGroup | unknown,
}

// org.example.daybook.drawer.knownEntry, unstable
struct KnownDrawerEntry {
    mirror?: Option<bool>,
}

// org.example.daybook.drawer.member, unstable
struct DrawerMember {
    identity: Option<org.example.daybook.defs#datumRef>,
    profile: Option<org.example.daybook.defs#datumRef>,
    removedAt?: Option<String>, // format datetime
    role: "memberRead" | "memberEdit" | "curator" | "memberManager" | "owner" | "relay" | String,
}

// org.example.daybook.drawer.metaDoc, unstable
struct DrawerMetaDoc {
    docId: String,
}

// org.example.daybook.drawer.roster, unstable
struct DrawerRoster {
    empty?: Option<bool>,
}

// org.example.daybook.drawer.rosterShard, unstable
struct DrawerRosterShard {
    empty?: Option<bool>,
}

// org.example.daybook.drawer.selfDoc, unstable
struct SelfDocLayout {
    empty?: bool,
}

// org.example.daybook.drawer.singleGroup, unstable
struct SingleGroupLayout {
    docsGroup: String,
    metaGroup: String,
    sensitiveGroup: String,
    sensitiveRoot: String,
}

// org.example.daybook.drawer.successor, unstable
struct DrawerSuccessor {
    drawerId: String,
}

// org.example.daybook.identity.did, unstable
struct Did {
    did: String,
    proof?: Option<String>,
}

// org.example.daybook.identity, unstable
struct Identity {
    alsoKnownAs: Vec<String>,
    method: org.example.daybook.identity.did | unknown,
}

// org.example.daybook.invite.admission, unstable
struct InviteAdmission {
    bidDoc: String,
    decidedAt?: Option<String>, // format datetime
    decidedBy?: Option<String>,
    deviceCard: String,
    displayName?: Option<String>,
    inviteDrawer: String,
    inviteRealm: String,
    inviteRealmDescriptor: String,
    offeredGroup: String,
    profileDoc?: Option<String>,
    proof: Vec<String>,
    status: "pending" | "admitted" | "rejected" | String,
}

// org.example.daybook.invite.bid, unstable
struct InviteBid {
    expiresAt?: Option<String>, // format datetime
    identity: Option<org.example.daybook.defs#datumRef>,
    kind: "drawerInvite" | "pairingInvite" | String,
    node: org.example.daybook.defs#datumRef,
    offeredGroup: String,
    profile: Option<org.example.daybook.defs#datumRef>,
    proof: Vec<String>,
}

// org.example.daybook.invite, unstable
struct Invite {
    bidAt: Vec<org.example.daybook.defs#datumRef>,
    collectAt: Vec<org.example.daybook.defs#datumRef>,
    expiresAt?: Option<String>, // format datetime
    inboxGroup?: Option<String>,
    kind: "drawerInvite" | "pairingInvite" | String,
    nonce: String,
    notice: InviteNotice,
    status: "open" | "closed" | String,
    targetCommitment: String,
    usher: org.example.daybook.defs#datumRef,
}

// org.example.daybook.invite.record, unstable
struct InviteRecord {
    bootstrap?: Option<InviteBootstrap>,
    createdAt: String, // format datetime
    createdBy: String,
    expiresAt?: Option<String>, // format datetime
    grantRole: "memberRead" | "memberEdit" | "curator" | "memberManager" | "relay" | String,
    inviteDescriptor: String,
    inviteDoc: String,
    inviteDrawer: String,
    kind: "drawerInvite" | "pairingInvite" | String,
    nonce: String,
    ownerDeviceBundle: String,
    ownerGroup: String,
    ownerStewardBundle: String,
    readerId: String,
    status: "open" | "closed" | "expired" | String,
    targetCommitment: String,
    usherBundle: String,
}

// org.example.daybook.nodeTicket, unstable
struct NodeTicket {
    addresses: Vec<String>,
    contactCard: String,
}

// org.example.daybook.profile.didKeyAttestation, unstable
struct DidKeyAttestation {
    did: String,
    signature: String,
    subject: org.example.daybook.defs#datumRef,
}

// org.example.daybook.profile, unstable
struct Profile {
    attestation?: Option<org.example.daybook.profile.didKeyAttestation | unknown>,
    displayName?: Option<String>,
}

// org.example.daybook.text, unstable
struct TextDatum {
    mime: String,
    value: String, // x-automerge "text"
}

struct ActorMetadata {
    actorUrl: String,
    createdAt?: Vec<String>, // each format date-time
    delegation?: Option<{ $bytes: String }>, // $bytes contentEncoding base64; x-automerge bytes; x-automerge "bytes"
    pubkey: MultibaseKey,
}

type Can = "none" | "read" | "edit";

struct DatumMetadata {
    deletedAt: Vec<String>, // each format date-time
    signatures?: Vec<{ $bytes: String }>, // each $bytes contentEncoding base64; each x-automerge bytes
    updatedAt?: Vec<String>, // each format date-time
    uuids?: Map<String, bool>, // key ^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$
}

type DrawerId = String;

struct DrawerRef {
    descriptor: ObjKey,
    drawer: DrawerId,
}

struct Entry {
    addedBy?: Option<MemberId>,
    item: org.example.daybook.drawer.entries.docItem | org.example.daybook.drawer.entries.drawerItem | unknown,
    origin: EntryKind,
    youCan: Can,
}

type EntryKind = "owned" | "shared";

type GroupKey = String;

struct InventoryEntry {
    doc: ObjKey,
    name: String,
}

struct InviteBootstrap {
    contactCard: String,
    via: org.example.daybook.defs#datumRef,
}

struct InviteNotice {
    summary?: Option<String>,
    title?: Option<String>,
}

type Level = "read" | "edit";

type MemberId = String;

type MultibaseKey = String;

type ObjKey = String;

struct RoleEntry {
    node: String,
    role: "owners" | "memberManagers" | "members" | "curators" | "relays" | "shared" | "meta" | "managerMeta" | "sensitive" | "links" | "delisted" | String,
}
```

## big_cabinet_core

```rust
pub use reference::ActorUrl;
pub use reference::DatumKey;
pub use reference::DatumPin;
pub use reference::DatumReference;
pub use reference::DatumTag;
pub use reference::DocId;
pub use reference::Location;
pub use reference::REFERENCE_SCHEME;
pub use reference::ReferenceDocId;
pub use reference::ReferenceError;
pub use reference::SELF_DOC;

pub static UNIVERSE: LazyLock<Universe> = _;
```

## big_cabinet_core::anchoring

```rust
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Accepts {
    Anyone,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnchorOffer {
    pub contact: Option<DatumReference>,
    pub nodes: Vec<DatumReference>,
    pub accepts: Accepts,
    pub limits: Limits,
    pub extra: Extra,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum AnchoringError {
    Context(method_core::ContextError),
    Denied,
    Capacity,
    Conflict,
    Terms,
    Unavailable,
}

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Anchorship {
    pub side: Side,
    pub contact: Option<DatumReference>,
    pub nodes: Vec<DatumReference>,
    pub counterparty: GroupKey,
    pub drawer: DrawerRef,
    pub member: Option<GroupKey>,
    pub status: Status,
    pub limits: Limits,
    pub requested_at: Timestamp,
    pub expires_at: Timestamp,
    pub introducer: GroupKey,
    pub device_card: Option<String>,
    pub extra: Extra,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompleteAnchoring {
    pub id: [u8; 16],
    pub wait_ms: u32,
}

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contact {
    pub petname: String,
    pub identities: Vec<DatumReference>,
    pub nodes: Vec<DatumReference>,
    pub extra: Extra,
}

#[macros::datum(authority = Identity::ID)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Did {
    pub did: String,
    pub proof: Option<String>,
    pub extra: Extra,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoverHostedDevices {
    pub wait_ms: u32,
}

#[macros::datum(authority = Drawer::ID, name = "anchor")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerAnchor {
    pub drawer: GroupKey,
    pub member: GroupKey,
    pub nodes: Vec<DatumReference>,
    pub expires_at: Timestamp,
    pub extra: Extra,
}

#[macros::datum(authority = Drawer::ID, name = "member")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerMember {
    pub role: MemberRole,
    pub identity: Option<DatumReference>,
    pub profile: Option<DatumReference>,
    pub removed_at: Option<Timestamp>,
    pub extra: Extra,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostedDevices {
    pub cards: Vec<String>,
}

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Identity {
    pub method: IdentityMethod,
    pub also_known_as: Vec<String>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum IdentityMethod {
    Did(Did),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}

#[macros::datum(closed)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    pub bytes: u64,
    pub objects: u32,
    pub concurrent: u32,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemberRole {
    MemberRead,
    MemberEdit,
    Curator,
    MemberManager,
    Owner,
    Relay,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeTicket {
    pub contact_card: String,
    pub addresses: Vec<String>,
    pub extra: Extra,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Pending,
    Blocked,
    Expired,
    Withdrawn,
    Active {
        id: [u8; 16],
        version: i64,
        terms: RequestAnchoring,
        service: crate::DocId,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestAnchoring {
    pub request: [u8; 16],
    pub reference: DrawerRef,
    pub introducer: [u8; 32],
    pub expires_at_ms: i64,
    pub limits: Limits,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    pub id: [u8; 16],
    pub terms: RequestAnchoring,
    pub deadline: i64,
    pub offer: Option<crate::drawer::service::PreparedAdmission>,
    pub outcome: Outcome,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Side {
    Requester,
    Host,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    Requested,
    Active,
    Ended,
    #[datum(other)]
    Unknown(String),
}
```

## big_cabinet_core::authority

```rust
pub const OPERATOR_OBJECT: &str = "is operator";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Actor {
    pub actor_id: Uuid7,
    pub url: String,
    pub public_key: MultibaseKey,
    pub certificate: Bytes,
    pub parent_actor_id: Option<Uuid7>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttenuateCapability {
    pub capability: CapId,
    pub rights: Rights,
    pub subject: Option<Uuid7>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum AuthorityServiceError {
    Context(ContextError),
    InvalidCapability,
    Unauthorized,
    Escalation,
    UnrecognizedActor,
    InvalidActorPath,
    ActorNotFound,
    StateCorrupt(String),
    Storage(String),
    Claim(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Authorization {
    pub authority: CapId,
    pub signer: CapId,
}
impl Authorization {
    pub const fn identity(capability: CapId) -> Self;
    pub fn id_text(id: CapId) -> String;
    pub fn header_value(&self) -> String;
    pub fn from_header_value(value: &str) -> Option<Self>;
    pub fn metadata(&self) -> HttpMetadata;
    pub fn from_metadata(metadata: &HttpMetadata) -> Result<Self, ContextError>;
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct CapId(_);
impl CapId {
    pub fn new_random() -> Self;
    pub const fn from_bytes(bytes: [u8; 16]) -> Self;
    pub fn as_bytes(&self) -> &[u8; 16];
}
impl std::fmt::Debug for CapId;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capability {
    pub capability_id: CapId,
    pub object: String,
    pub rights: Rights,
    pub issuer_id: Uuid7,
    pub subject: Option<Uuid7>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityChange {
    pub status: CapabilityStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CapabilityStatus {
    Live,
    Retracted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectCapability {
    pub capability: CapId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintCapability {
    pub issuer: CapId,
    pub parent: Option<CapId>,
    pub dependencies: Vec<CapId>,
    pub object: String,
    pub rights: Rights,
    pub subject: Option<Uuid7>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Namespace {
    pub namespace_id: Uuid7,
    pub capability: CapId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObserveCapability {
    pub capability: CapId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenActor {
    pub parent: CapId,
    pub path: String,
    pub rights: Rights,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenedActor {
    pub actor: Actor,
    pub capability: CapId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveActor {
    pub actor_id: Uuid7,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveAuthority {
    pub capability: CapId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedAuthority {
    pub capability: Capability,
    pub actor: Option<Actor>,
}
impl ResolvedAuthority {
    pub fn is_operator_root(&self) -> bool;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetractCapability {
    pub via: CapId,
    pub capability: CapId,
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub struct Rights(_);
impl Rights {
    pub const USE: Self = _;
    pub const NARROW: Self = _;
    pub const MINT_CHILD: Self = _;
    pub const DELEGATE: Self = _;
    pub const fn all() -> Self;
    pub const fn empty() -> Self;
    pub const fn is_empty(self) -> bool;
    pub const fn contains(self, other: Self) -> bool;
    pub const fn is_subset_of(self, other: Self) -> bool;
    pub fn bits_i64(self) -> i64;
    pub fn from_bits(bits: i64) -> Option<Self>;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for Rights;
impl Serialize for Rights;
impl std::fmt::Debug for Rights;
impl std::fmt::Display for Rights;
impl std::ops::BitOr for Rights;
impl<'de> Deserialize<'de> for Rights;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignDatumClaim {
    pub via: CapId,
    pub claim: DatumClaim,
}
```

## big_cabinet_core::datum

```rust
pub use datum_core::DatumMember;
pub use datum_core::DatumShape;
pub use datum_core::Extra;
pub use datum_core::InvalidNsid;
pub use datum_core::KnownString;
pub use datum_core::Member;
pub use datum_core::MemberSchema;
pub use datum_core::Nsid;
pub use datum_core::Openness;
pub use datum_core::Shape;
pub use datum_core::ShapeError;
pub use datum_core::ShapeFlag;
pub use datum_core::Tagging;
pub use datum_core::UnionLayout;
pub use datum_core::UnknownMember;
pub use datum_core::check_shape;
pub use datum_core::const_format;
pub use datum_core::deserialize_closed_str;
pub use datum_core::deserialize_known_str;
pub use datum_core::deserialize_union;
pub use datum_core::is_nsid;
pub use datum_core::is_nsid_authority;
pub use datum_core::serialize_member;
pub use datum_core::str_eq;
pub use datum_core::string_schema;
pub use datum_core::union_schema;

pub const KEYWORD: &str = "x-automerge";

#[derive(Debug, Clone)]
pub struct Bundle<'a> {
    pub cartridge: &'a Universe,
    pub dependencies: Vec<&'a Universe>,
}
impl Bundle<'_> {
    pub fn validate_lexicon(
        &self,
        tag: &str,
        primary: &Value,
        carried: &[&Value],
    ) -> Result<CompiledSchema>;
}
impl<'a> Bundle<'a> {
    pub fn new(cartridge: &'a Universe, dependencies: Vec<&'a Universe>) -> Self;
    pub fn definitions(&self) -> Vec<Declared<'a>>;
    pub fn resolve(&self, name: &str) -> Option<&'a Schema>;
    pub fn validate(&self) -> Result<Vec<ShapeFlag>, UniverseError>;
    pub fn member_definition(&self, name: &str) -> Option<&Schema>;
    pub fn document(&self, datum_name: &str) -> Option<Schema>;
    pub fn lexicons(&self) -> Result<Vec<Lexicon>, LexiconError>;
    pub fn contracts(&self) -> Result<Vec<Contract>, LexiconError>;
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Bytes(pub Vec<u8>);
impl Bytes {
    pub fn as_slice(&self) -> &[u8];
}
impl From<Vec<u8>> for Bytes;
impl JsonSchema for Bytes;
impl Serialize for Bytes;
impl autosurgeon::Hydrate for Bytes;
impl autosurgeon::Reconcile for Bytes;
impl<'de> Deserialize<'de> for Bytes;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    Bytes,
    Timestamp,
    Counter,
    Float,
    Text,
    Uint,
    Datetime,
}
impl Codec {
    pub const ALL: [Codec; 7] = _;
    pub const fn name(self) -> &'static str;
    pub fn of(schema: &Value) -> Result<Option<Self>, CodecError>;
}

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    Unknown { stated: String },
    NotASpelling { stated: Value },
    NotBytes { found: &'static str },
    NotBase64 { stated: Value },
    NotAnInstant { stated: String },
    NotACounter { found: &'static str },
    NotAText { found: &'static str },
    NotADatumReference { form: &'static str, stated: String, reason: String },
    NotAFloat { stated: String },
    KindMismatch { found: &'static str },
    NotAJsonNumber { stated: f64 },
    InvalidSchema { message: String },
    SchemaViolation { path: String, message: String },
    NotAJsonInteger { stated: String },
    NonIntegralInteger { stated: String },
    NormalizationLimit { limit: usize },
    NormalizationAmbiguous,
    ReservedKey { key: String },
    Undefined { name: String },
    NotAReference { stated: String },
    NoBranch { kind: &'static str },
    Composed { keyword: &'static str },
    Unresolved { chain: String },
    Undeclared { held: &'static str },
    CounterDelta { base: i64, submitted: i64 },
    Unrepresentable { held: &'static str, found: String },
    Reconcile(autosurgeon::reconcile::ReconcileError),
    Automerge { source: automerge::AutomergeError },
    At { path: String, source: Box<CodecError> },
}

#[derive(Debug, Clone)]
pub struct CompiledSchema { /* private fields */ }
impl CompiledSchema {
    pub fn compile(document: Value) -> Result<Self, CodecError>;
    pub fn document(&self) -> &Value;
    pub fn member(&self, path: &[&str]) -> Result<Self, CodecError>;
    pub fn declares_references(&self) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Counter(_);
impl Counter {
    pub fn new(value: i64) -> Self;
    pub fn value(self) -> i64;
}
impl From<i64> for Counter;
impl JsonSchema for Counter;
impl Serialize for Counter;
impl autosurgeon::Hydrate for Counter;
impl autosurgeon::Reconcile for Counter;
impl<'de> Deserialize<'de> for Counter;

#[derive(Debug, Clone)]
pub struct DatumDecl {
    pub id: String,
    pub name: String,
    pub schema: Schema,
    pub flags: Vec<ShapeFlag>,
}

#[derive(Debug, Clone)]
pub struct Declaration {
    pub datum: DatumDecl,
    pub types: Vec<TypeDecl>,
}
impl Declaration {
    pub fn of<T>() -> Result<Self, crate::datum::ShapeError>
    where
        T: DatumMember + DatumShape + JsonSchema;
    pub fn assemble<T>() -> Result<Self, crate::datum::ShapeError>
    where
        T: DatumMember + DatumShape + JsonSchema;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredReference {
    pub path: String,
    pub reference: DatumReference,
    pub heads: Vec<ChangeHash>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct F64(pub f64);
impl From<f64> for F64;
impl JsonSchema for F64;
impl Serialize for F64;
impl autosurgeon::Hydrate for F64;
impl autosurgeon::Reconcile for F64;
impl<'de> Deserialize<'de> for F64;

#[derive(Debug, thiserror::Error)]
pub struct GrammarError {
    pub path: String,
    pub reason: String,
}

#[derive(Debug, Clone)]
pub struct Lexicon {
    pub id: String,
    pub file: Value,
}

#[derive(Debug, thiserror::Error)]
pub enum LexiconAdmissionError {
    Invalid { path: String, reason: String },
    Bundle(super::UniverseError),
    Compilation(Box<CodecError>),
}
impl From<GrammarError> for LexiconAdmissionError;

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum LexiconError {
    NotAligned { id: String, reason: String },
}

pub struct PositionValidator(_);
impl PositionValidator {
    pub fn is_valid(&self, value: &Value) -> bool;
    pub fn violations(&self, value: &Value) -> Vec<String>;
}

#[derive(Debug)]
pub struct Stored { /* private fields */ }
impl Stored {
    pub fn check(schema: &CompiledSchema, value: Value) -> Result<Self, CodecError>;
    pub fn value(&self) -> &Value;
    pub fn into_value(self) -> Value;
}

#[derive(Debug)]
pub struct Text(pub autosurgeon::Text);
impl Text {
    pub fn as_str(&self) -> &str;
}
impl From<&str> for Text;
impl From<String> for Text;
impl From<autosurgeon::Text> for Text;
impl JsonSchema for Text;
impl Serialize for Text;
impl autosurgeon::Hydrate for Text;
impl autosurgeon::Reconcile for Text;
impl<'de> Deserialize<'de> for Text;

#[derive(Debug, Clone)]
pub struct TypeDecl {
    pub name: String,
    pub schema: Schema,
}

#[derive(Debug, Clone, Default)]
pub struct Universe {
    pub datums: Vec<DatumDecl>,
    pub types: Vec<TypeDecl>,
}
impl Universe {
    pub fn collect(declarations: impl IntoIterator<Item = Declaration>) -> Self;
}

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum UniverseError {
    DuplicateId { id: String },
    Conflict { name: String, first: String, second: String },
    Undeclared { name: String, referenced_by: String },
}

pub fn admit_lexicon(
    tag: &str,
    primary: &Value,
    carried: &[&Value],
    supplement: Option<&Value>,
) -> Result<CompiledSchema>;
pub fn codec_schema(codec: Codec, schema: Schema) -> Schema;
pub fn compile_position(
    primary: &Value,
    carried: &[&Value],
    position: &Value,
    path: &str,
) -> Result<PositionValidator>;
pub fn declared_references(
    schema: &CompiledSchema,
    value: &Value,
) -> Vec<DeclaredReference>;
pub fn hydrate_value<D: ReadDoc>(
    doc: &D,
    obj: &ObjId,
    prop: Prop<'_>,
    schema: &CompiledSchema,
) -> Result<Value, HydrateError>;
pub fn parse_ref(target: &str) -> Option<(Option<&str>, Option<&str>)>;
pub fn reconcile_json_atomic<'a>(
    mut doc: Transaction<'a>,
    schema: &CompiledSchema,
    obj: &ObjId,
    prop: Prop<'_>,
    value: Value,
) -> Result<Transaction<'a>, CodecError>;
pub fn reconcile_json_in(
    doc: &mut Transaction<'_>,
    schema: &CompiledSchema,
    obj: &ObjId,
    prop: Prop<'_>,
    value: Value,
) -> Result<(), CodecError>;
pub fn rust_number_formats_to_bounds(schema: &mut Value) -> Result<(), String>;
pub fn validate_object_schema(
    lexicons: &BTreeMap<&str, &Map<String, Value>>,
    target: &str,
    path: &str,
) -> Result<()>;
pub fn validate_object_value(
    lexicons: &BTreeMap<&str, &Map<String, Value>>,
    target: &str,
    value: &Value,
    path: &str,
) -> Result<()>;
```

## big_cabinet_core::datum::lexicon

`#[cfg(feature = "schemars")]`

```rust
pub fn project_datum(id: &str, document: &Value) -> Result<Value, String>;
pub fn project_position(
    schema: &Value,
    definitions: &Map<String, Value>,
) -> Result<Value, String>;
```

## big_cabinet_core::datum::operation

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OperationKind {
    Query,
    Procedure,
    Subscription,
}
impl OperationKind {
    pub fn parse(kind: &str) -> Option<Self>;
    pub fn as_str(self) -> &'static str;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaRef<'a> {
    pub path: String,
    pub target: &'a str,
}

pub fn validate<'a>(
    kind: OperationKind,
    defs: &'a Map<String, Value>,
    path: &str,
) -> Result<Vec<SchemaRef<'a>>>;
```

## big_cabinet_core::dmeta

```rust
pub use big_sync_core::ObjKey as DocId;

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorMetadata {
    pub created_at: Vec<Timestamp>,
    pub pubkey: MultibaseKey,
    pub actor_url: String,
    pub delegation: Option<Bytes>,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attribution {
    pub issuer: MultibaseKey,
    pub actor_uuid: Uuid7,
    pub pubkey: MultibaseKey,
    pub actor_url: String,
}
impl Attribution {
    pub fn signing_bytes(&self) -> Result<Vec<u8>, AttributionError>;
    pub fn certificate(
        &self,
        signature: SignatureBytes,
    ) -> Result<Bytes, AttributionError>;
    pub fn verify(
        certificate: &Bytes,
        expected_issuer: &MultibaseKey,
        actor_uuid: Uuid7,
        actor: &ActorMetadata,
    ) -> Result<Self, AttributionError>;
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AttributionError {
    Unsupported(&'static str),
    Malformed(&'static str),
    InvalidSignature,
    WrongIssuer,
    WrongBinding,
    ResourceLimit,
}

#[macros::datum(authority = "org.example.daybook", name = "branch")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchPath {
    pub path: String,
    pub from: Option<crate::DatumPin>,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Bytes(_);
impl Bytes {
    pub fn as_slice(&self) -> &[u8];
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for Bytes;
impl From<Vec<u8>> for Bytes;
impl Serialize for Bytes;
impl<'de> Deserialize<'de> for Bytes;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanonicalF64(_);
impl CanonicalF64 {
    pub fn new(value: f64) -> Self;
    pub fn get(self) -> f64;
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Cid(_);
impl Cid {
    pub fn as_bytes(&self) -> &[u8; CID_LENGTH];
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for Cid;
impl Serialize for Cid;
impl TryFrom<&[u8]> for Cid;
impl<'de> Deserialize<'de> for Cid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClaimOperation {
    Set,
    Remove,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatumClaim {
    pub origin_document: DocId,
    pub datum_key: DatumKey,
    pub chosen_uuid: Uuid7,
    pub actor_uuid: Uuid7,
    pub operation: ClaimOperation,
    pub value_cid: Option<Cid>,
    pub predecessors: Vec<SignatureId>,
}
impl DatumClaim {
    pub fn cbor_fields(&self) -> Result<Vec<u8>, DmetaError>;
    pub fn signing_bytes(&self) -> Result<Vec<u8>, DmetaError>;
    pub fn from_cbor_fields(bytes: &[u8]) -> Result<Self, DmetaError>;
    pub fn from_signing_bytes(bytes: &[u8]) -> Result<Self, DmetaError>;
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatumMetadata {
    pub uuids: BTreeMap<Uuid7, bool>,
    pub updated_at: Vec<Timestamp>,
    pub deleted_at: Vec<Timestamp>,
    pub signatures: Vec<DatumSignature>,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatumSignature {
    pub actor_uuid: Uuid7,
    pub signature: SignatureBytes,
    pub doc_uuid: Uuid7,
    pub message: Option<Bytes>,
    pub inherited: Option<InheritedWitness>,
    pub extra: crate::datum::Extra,
}
impl DatumSignature {
    pub const PACKED_LENGTH: usize = _;
    pub fn packed(&self) -> [u8; Self::PACKED_LENGTH];
    pub fn from_packed(bytes: &[u8]) -> Result<Self, DmetaError>;
    pub fn authenticate(
        &self,
        actor: &ActorMetadata,
        reconstructed: Option<&DatumClaim>,
    ) -> Result<SignedDatumClaim, DmetaError>;
    pub fn carry_message(&mut self, claim: &DatumClaim) -> Result<(), DmetaError>;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for DatumSignature;
impl Serialize for DatumSignature;
impl<'de> Deserialize<'de> for DatumSignature;

#[derive(Debug, Clone, Copy)]
pub enum DatumValue<'a> {
    Missing,
    Removed,
    Present(&'a NativeValue),
}

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dmeta {
    pub created_at: Timestamp,
    pub actors: BTreeMap<Uuid7, ActorMetadata>,
    pub doc_uuids: BTreeMap<Uuid7, DocId>,
    pub datums: BTreeMap<DatumKey, DatumMetadata>,
    pub extra: crate::datum::Extra,
}
impl Dmeta {
    pub fn new(created_at: Timestamp) -> Self;
    pub fn doc_uuid(
        &mut self,
        document: &DocId,
        minted: Uuid7,
    ) -> Result<Uuid7, DmetaError>;
    pub fn has_concurrent_creation(&self, key: &DatumKey) -> bool;
    pub fn hydrate_for<D: ReadDoc>(
        doc: &D,
        object: &ObjId,
        prop: autosurgeon::Prop<'_>,
        schema: &DmetaSchema,
        read: &DmetaRead<'_>,
    ) -> Result<Self, StorageError>;
    pub fn hydrate<D: ReadDoc>(
        doc: &D,
        object: &ObjId,
        prop: autosurgeon::Prop<'_>,
        schema: &CompiledSchema,
    ) -> Result<Self, StorageError>;
    pub fn write_atomic<'a>(
        &self,
        mut tx: Transaction<'a>,
        schema: &DmetaSchema,
        object: &ObjId,
        prop: autosurgeon::Prop<'_>,
        write: &DmetaWrite<'_>,
    ) -> Result<Transaction<'a>, StorageError>;
    pub fn write_in(
        &self,
        tx: &mut Transaction<'_>,
        schema: &DmetaSchema,
        object: &ObjId,
        prop: autosurgeon::Prop<'_>,
        write: &DmetaWrite<'_>,
    ) -> Result<(), StorageError>;
    pub fn verify_datum(
        &self,
        key: &DatumKey,
        current: DatumValue<'_>,
        reconstructed: &BTreeMap<SignatureBytes, DatumClaim>,
        issuers: &BTreeMap<Uuid7, MultibaseKey>,
    ) -> VerificationState;
}

#[derive(Debug, thiserror::Error)]
pub enum DmetaError {
    InvalidUuidVersion,
    ReboundAlias,
    MissingMessage,
    WrongContext,
    InvalidClaim,
    MalformedClaim(&'static str),
    InvalidPublicKey,
    InvalidSignature,
    MalformedSignatureEntry,
}

#[derive(Debug, Clone, Copy)]
pub struct DmetaRead<'a> {
    pub datums: &'a BTreeSet<DatumKey>,
    pub actor: Uuid7,
    pub document: &'a DocId,
}

#[derive(Debug, Clone)]
pub struct DmetaSchema { /* private fields */ }
impl DmetaSchema {
    pub fn new(root: CompiledSchema) -> Result<Self, CodecError>;
    pub fn root(&self) -> &CompiledSchema;
}

#[derive(Debug, Clone, Copy)]
pub struct DmetaWrite<'a> {
    pub datums: &'a BTreeSet<DatumKey>,
    pub actor: Uuid7,
    pub doc_uuid: Uuid7,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocIdentity {
    pub id: DocId,
    pub created_at: Timestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Evidence {
    Present,
    Missing,
    Invalid,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InheritedWitness {
    pub origin_doc: DocId,
    pub message: Bytes,
    pub value: Option<Bytes>,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MultibaseKey(_);
impl MultibaseKey {
    pub fn as_bytes(&self) -> &[u8; 32];
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for MultibaseKey;
impl FromStr for MultibaseKey;
impl Serialize for MultibaseKey;
impl TryFrom<&[u8]> for MultibaseKey;
impl std::fmt::Display for MultibaseKey;
impl<'de> Deserialize<'de> for MultibaseKey;

#[derive(Debug, Clone)]
pub struct NativeReadBudget {
    pub nodes: usize,
    pub bytes: usize,
    pub max_depth: usize,
}
impl NativeReadBudget {
    pub fn charge_json(
        &mut self,
        value: &serde_json::Value,
    ) -> Result<(), NativeReadError>;
}
impl Default for NativeReadBudget;

#[derive(Debug, thiserror::Error)]
pub enum NativeReadError {
    Automerge(automerge::AutomergeError),
    Unsupported(&'static str),
    ResourceLimit { limit: ResourceLimit, needed: usize, available: usize },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativeValue {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(CanonicalF64),
    Str(String),
    Bytes(Vec<u8>),
    Timestamp(i64),
    Counter(i64),
    Text(String),
    List(Vec<NativeValue>),
    Map(BTreeMap<String, NativeValue>),
}
impl NativeValue {
    pub fn read_at<D: ReadDoc + ?Sized>(
        doc: &D,
        object: &ObjId,
        prop: impl Into<Prop>,
    ) -> Result<Option<Self>, NativeReadError>;
    pub fn read_at_heads<D: ReadDoc + ?Sized>(
        doc: &D,
        object: &ObjId,
        prop: impl Into<Prop>,
        heads: &[ChangeHash],
        budget: &mut NativeReadBudget,
    ) -> Result<Option<Self>, NativeReadError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResourceLimit {
    Bytes,
    Nodes,
    Depth,
}
impl ResourceLimit {
    pub fn name(self) -> &'static str;
    pub fn default_maximum(self) -> usize;
}
impl std::fmt::Display for ResourceLimit;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SignatureBytes(_);
impl SignatureBytes {
    pub fn as_bytes(&self) -> &[u8; 64];
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for SignatureBytes;
impl Serialize for SignatureBytes;
impl TryFrom<&[u8]> for SignatureBytes;
impl<'de> Deserialize<'de> for SignatureBytes;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SignatureChecks {
    pub message: Evidence,
    pub attribution: Evidence,
    pub value: Evidence,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SignatureId(_);
impl SignatureId {
    pub fn as_bytes(&self) -> &[u8; CID_LENGTH];
}
impl TryFrom<&[u8]> for SignatureId;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedDatumClaim {
    pub actor_public_key: MultibaseKey,
    pub signature: SignatureBytes,
    pub claim: DatumClaim,
}
impl SignedDatumClaim {
    pub fn from_signature(
        claim: DatumClaim,
        actor_public_key: MultibaseKey,
        signature: SignatureBytes,
    ) -> Result<Self, DmetaError>;
    pub fn verify(&self) -> Result<(), DmetaError>;
    pub fn signature_id(&self) -> Result<SignatureId, DmetaError>;
    pub fn value_evidence(&self, current: DatumValue<'_>) -> Evidence;
}

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    Codec(Box<CodecError>),
    Hydrate(autosurgeon::HydrateError),
    Automerge(automerge::AutomergeError),
    Json(serde_json::Error),
    ReboundBinding { index: &'static str, uuid: String },
    UnexpectedStorage { object: ObjId, prop: automerge::Prop, expected: ObjType },
}
impl From<CodecError> for StorageError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct Uuid7(_);
impl Uuid7 {
    pub fn new() -> Self;
    pub fn as_uuid(&self) -> &Uuid;
    pub fn unix_millis(&self) -> u64;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for Uuid7;
impl Default for Uuid7;
impl TryFrom<Uuid> for Uuid7;
impl std::fmt::Display for Uuid7;
impl<'de> Deserialize<'de> for Uuid7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerificationState {
    Accepted,
    Pending,
    Rejected,
    Uncovered,
}

pub fn cid_of(bytes: &[u8]) -> Cid;
pub fn datum_verification(
    states: impl IntoIterator<Item = VerificationState>,
) -> VerificationState;
pub fn encode_native(value: &NativeValue) -> Vec<u8>;
pub fn fold_checks(checks: SignatureChecks) -> VerificationState;
pub fn signature_id(
    actor_public_key: &MultibaseKey,
    signature: &SignatureBytes,
) -> SignatureId;
```

## big_cabinet_core::dnode

```rust
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DnodeAddress {
    Iroh(String),
}
impl DnodeAddress {
    pub fn iroh(ticket: impl Into<String>) -> Result<Self, InvalidDnodeAddress>;
    pub fn transport(&self) -> &'static str;
    pub fn target(&self) -> &str;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for DnodeAddress;
impl FromStr for DnodeAddress;
impl Serialize for DnodeAddress;
impl fmt::Display for DnodeAddress;
impl<'de> Deserialize<'de> for DnodeAddress;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidDnodeAddress {
    MissingScheme,
    MissingTarget,
    UnknownTransport(String),
    EmptyTarget,
    LeadingDelimiter,
    InvalidCharacters,
}
```

## big_cabinet_core::doc

```rust
pub use automerge::ChangeHash;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum At {
    Current,
    Heads(Vec<ChangeHash>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchDoc {
    pub capability: CapId,
    pub command: CommandId,
    pub doc_id: DocId,
    pub at: At,
    pub path: String,
    pub stealth: bool,
    pub placement: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct CommandId(_);
impl CommandId {
    pub const MAX_BYTES: usize = 256;
    pub fn as_str(&self) -> &str;
}
impl TryFrom<String> for CommandId;
impl std::fmt::Display for CommandId;
impl<'de> Deserialize<'de> for CommandId;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateDoc {
    pub capability: CapId,
    pub command: CommandId,
    pub placement: String,
    pub datums: BTreeMap<DatumKey, Json>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatumAuthor {
    pub actor: Uuid7,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatumClaimEvidence {
    pub marker: String,
    pub result: SignatureEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatumClaimsInspection {
    pub doc_id: DocId,
    pub datum_key: DatumKey,
    pub heads: Vec<ChangeHash>,
    pub scope: EvidenceScope,
    pub evidence: Vec<DatumClaimEvidence>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DatumEvent {
    Datum { revision: u64, doc_id: DocId, datum_key: DatumKey, datum: ObservedDatum },
    Leave { revision: u64, doc_id: DocId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DatumKinds {
    All,
    Only(BTreeSet<DatumTag>),
}
impl DatumKinds {
    pub fn allows(&self, key: &DatumKey) -> bool;
    pub fn covers(&self, other: &Self) -> bool;
    pub fn admits_nothing(&self) -> bool;
    pub fn union(self, other: Self) -> Self;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatumListing {
    pub heads: Vec<ChangeHash>,
    pub datums: BTreeMap<DatumKey, DatumVersion>,
    pub authors: BTreeMap<DatumKey, Vec<DatumAuthor>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DatumPage {
    pub events: Vec<DatumEvent>,
    pub through: u64,
    pub caught_up: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatumPatch {
    pub set: BTreeMap<DatumKey, Json>,
    pub remove: BTreeSet<DatumKey>,
}
impl DatumPatch {
    pub fn is_empty(&self) -> bool;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DatumRead {
    Accepted { value: Json, version: DatumVersion, authors: Vec<DatumAuthor> },
    Absent { version: DatumVersion },
    Pending { reason: String, version: DatumVersion, value: Option<Json> },
    Rejected { reason: String },
    Undecodable { reason: String, version: DatumVersion },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DatumRefSelector {
    Origin { doc_id: DocId, datum_key: Option<DatumKey> },
    Target { doc_id: DocId, datum_key: Option<DatumKey> },
}

pub trait DatumStore: Clone + Send + 'static {
    fn owns(key: &DatumKey) -> bool;
    fn hydrate(read: &DatumsRead) -> Self;
    fn diff(before: &Self, after: &Self) -> Result<DatumPatch, StoreError>;
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatumVersion {
    pub heads: Vec<ChangeHash>,
    pub clock: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DatumsRead {
    pub heads: Vec<ChangeHash>,
    pub datums: BTreeMap<DatumKey, DatumRead>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocAvailability {
    pub doc_id: DocId,
    pub local_usability: LocalDocUsability,
    pub sync_demand: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocScope {
    pub read: BTreeMap<DocId, DatumKinds>,
    pub write: BTreeMap<DocId, DatumKinds>,
    pub create: BTreeSet<String>,
    pub drawers: BTreeMap<DocId, DrawerReach>,
    pub drawer_steward: bool,
}
impl DocScope {
    pub fn read_all<I>(documents: I) -> BTreeMap<DocId, DatumKinds>
    where
        I: IntoIterator<Item = DocId>;
    pub fn ensure_doc_ids(&self) -> Result<(), DocsError>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum DocsError {
    Context(ContextError),
    Denied,
    Authority(AuthorityServiceError),
    AuthorityUnavailable(String),
    Access(String),
    Repository(String),
    DocNotFound { doc_id: DocId },
    UnknownHeads { doc_id: DocId, heads: Vec<ChangeHash> },
    InvalidCommand,
    InvalidDocId { doc_id: DocId },
    CommandInFlight { command: CommandId },
    CommandReused { command: CommandId },
    UnknownSchema { datum_tag: String },
    SystemDatum { datum_key: DatumKey },
    SetAndRemoved { datum_key: DatumKey },
    InvalidValue { datum_key: DatumKey, reason: String },
    InvalidSlot { datum_key: DatumKey, reason: String },
    ValueTooLarge {
        datum_key: DatumKey,
        limit: ResourceLimit,
        observed: u64,
        maximum: u64,
    },
    Conflict { heads: Vec<ChangeHash>, datums: BTreeMap<DatumKey, DatumVersion> },
    BaseNotAccepted { datum_key: DatumKey, verdict: Unaccepted },
    Pending { reason: String },
    ResourceRefused { reason: String },
    Unsupported { reason: String },
    MalformedEvidence { reason: String },
    UnrelatedHistory,
}
impl DocsError {
    pub fn ensure_doc_id(doc_id: &DocId) -> Result<(), Self>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerReach {
    pub access: DrawerAccess,
    pub read: DatumKinds,
    pub write: DatumKinds,
}
impl DrawerReach {
    pub fn all_kinds(access: DrawerAccess) -> Self;
    pub fn readable(&self) -> &DatumKinds;
    pub fn covers(&self, other: &Self) -> bool;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EvidenceScope {
    UnsafeUnattributedSignatureEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetDocAvailability {
    pub capability: CapId,
    pub doc_id: DocId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectDatumClaims {
    pub capability: CapId,
    pub doc_id: DocId,
    pub datum_key: DatumKey,
    pub heads: Vec<ChangeHash>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListDatums {
    pub capability: CapId,
    pub doc_id: DocId,
    pub at: At,
    pub with_authors: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LocalDocUsability {
    NotObserved,
    NoLocalContent,
    PendingMaterialization,
    Usable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeDoc {
    pub capability: CapId,
    pub command: Option<CommandId>,
    pub drawer: DrawerId,
    pub source_id: DocId,
    pub at: At,
    pub target_id: DocId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintDocCapability {
    pub capability: Option<CapId>,
    pub scope: DocScope,
    pub rights: Rights,
    pub subject: Option<Uuid7>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObserveDocAvailability {
    pub capability: CapId,
    pub doc_id: DocId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ObservedDatum {
    Present { doc_heads: Vec<ChangeHash>, version: DatumVersion },
    Removed { doc_heads: Option<Vec<ChangeHash>>, version: DatumVersion },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PollDatums {
    pub capability: CapId,
    pub predicate: Predicate,
    pub datums: DatumSelection,
    pub after: u64,
    pub limit: u32,
    pub hold_ms: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueriedDatumRef {
    pub origin_doc_id: DocId,
    pub origin_datum_key: DatumKey,
    pub path: String,
    pub target_doc_id: DocId,
    pub target_datum_key: DatumKey,
    pub ref_heads: Vec<ChangeHash>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueriedDatumRefs {
    pub refs: Vec<QueriedDatumRef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryDatumRefs {
    pub capability: CapId,
    pub drawer_id: Option<DocId>,
    pub selector: DatumRefSelector,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadDatums {
    pub doc_id: DocId,
    pub at: At,
    pub datums: Option<BTreeSet<DatumKey>>,
    pub optimistic: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SignatureEvidence {
    VerifiedSignature { evidence: Box<VerifiedSignatureEvidence> },
    Pending { reason: String },
    ResourceRefused { reason: String },
    Unsupported { reason: String },
    ProvenForgery { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum StoreError {
    Docs(DocsError),
    DocsUnavailable(String),
    AccessLost,
    InvalidEdit(String),
}
impl From<ContextError> for StoreError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreSnapshot<S> {
    pub heads: Vec<ChangeHash>,
    pub value: S,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Unaccepted {
    Pending { reason: String },
    Rejected { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnsafeDatumInspection {
    pub native_value: Option<Bytes>,
    pub schema_known: bool,
    pub claims: DatumClaimsInspection,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnsafeInspectDatum {
    pub capability: CapId,
    pub doc_id: DocId,
    pub datum_key: DatumKey,
    pub heads: Vec<ChangeHash>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedSignatureEvidence {
    pub signature: DatumSignature,
    pub actor_public_key: MultibaseKey,
    pub claim: DatumClaim,
    pub introduction_marker: String,
    pub introduction_hash: ChangeHash,
    pub parents: Vec<ChangeHash>,
    pub resulting_heads: Vec<ChangeHash>,
    pub automerge_actor: Bytes,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WriteDatums {
    pub command: Option<CommandId>,
    pub drawer: DrawerId,
    pub doc_id: DocId,
    pub mode: WriteMode,
    pub set: BTreeMap<DatumKey, Json>,
    pub remove: BTreeSet<DatumKey>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteMode {
    IfDocUnchanged { heads: Vec<ChangeHash> },
    IfDatumsUnchanged { datums: BTreeMap<DatumKey, DatumVersion> },
    AtHeads { heads: Vec<ChangeHash> },
    AtCurrent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteReceipt {
    pub doc_id: DocId,
    pub heads: Vec<ChangeHash>,
}
```

## big_cabinet_core::doc_ticket

```rust
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum DocAccess {
    PrekeyBundle(PrekeyBundleAccess),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DocTicket {
    pub drawer: DrawerId,
    pub descriptor: Option<DocId>,
    pub doc: DocId,
    pub access: DocAccess,
    pub via: Vec<DatumReference>,
    pub extra: Extra,
}

#[macros::datum(authority = DocTicket::ID, name = "prekeyBundle")]
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrekeyBundleAccess {
    pub bundle: String,
    pub extra: Extra,
}
impl fmt::Debug for PrekeyBundleAccess;
```

## big_cabinet_core::dpath

```rust
#[macros::datum(authority = "org.example.daybook", name = "dpath")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DpathClaim {
    pub targets: Option<Vec<DatumPin>>,
    pub extra: crate::datum::Extra,
}
impl DpathClaim {
    pub fn primary() -> Self;
    pub fn slot_dpath(slot: &[u8]) -> Result<Dpath, DpathSlotError>;
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DpathSlotError {
    NotUtf8,
    Invalid(InvalidDpath),
}
```

## big_cabinet_core::drawer

```rust
pub use entries::AddEntry;
pub use entries::Added;
pub use entries::Can;
pub use entries::Change;
pub use entries::CreateDoc;
pub use entries::Created;
pub use entries::DenyAction;
pub use entries::DocItem;
pub use entries::DrawerItem;
pub use entries::Entry;
pub use entries::EntryError;
pub use entries::EntryPage;
pub use entries::GoneChange;
pub use entries::Item;
pub use entries::Level;
pub use entries::ListEntries;
pub use entries::MemberId;
pub use entries::NoShare;
pub use entries::PutChange;
pub use entries::RemoveEntry;
pub use entries::Removed;
pub use entries::Share;
pub use entries::ShareDoc;
pub use entries::ShareGrant;
pub use entries::ShareId;
pub use entries::Shared;
pub use entries::Unshare;

#[macros::datum(authority = "org.example.daybook")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Drawer {
    pub layout: DrawerLayout,
    pub extra: crate::datum::Extra,
}
impl Drawer {
    pub fn groups(&self) -> Option<DrawerGroups>;
    pub fn sensitive_root(&self) -> Option<DocId>;
    pub fn self_doc() -> Self;
    pub fn single_group(
        meta_group: GroupKey,
        docs_group: GroupKey,
        sensitive_group: GroupKey,
        sensitive_root: DocId,
    ) -> Self;
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum DrawerAccess {
    Relay,
    Read,
    Write,
    Admin,
}
impl DrawerAccess {
    pub const ALL: [DrawerAccess; 4] = _;
    pub fn as_str(self) -> &'static str;
}
impl FromStr for DrawerAccess;
impl fmt::Display for DrawerAccess;

#[macros::datum(authority = Drawer::ID, name = "childEntry")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerChildEntry {
    pub empty: Option<bool>,
    pub removals: BTreeMap<String, jiff::Timestamp>,
    pub extra: crate::datum::Extra,
}
impl DrawerChildEntry {
    pub fn listed() -> Self;
    pub fn removed(id: impl Into<String>, at: jiff::Timestamp) -> Self;
    pub fn is_listed(&self) -> bool;
    pub fn is_removed(&self) -> bool;
}

#[macros::datum(authority = Drawer::ID, name = "docEntry")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerDocEntry {
    pub empty: Option<bool>,
    pub removals: BTreeMap<String, jiff::Timestamp>,
    pub extra: crate::datum::Extra,
}
impl DrawerDocEntry {
    pub fn listed() -> Self;
    pub fn removed(id: impl Into<String>, at: jiff::Timestamp) -> Self;
    pub fn is_listed(&self) -> bool;
    pub fn is_removed(&self) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerGroups {
    pub meta_group: GroupKey,
    pub docs_group: GroupKey,
    pub sensitive_group: GroupKey,
}

pub type DrawerId = DocId;

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum DrawerLayout {
    SelfDoc(SelfDocLayout),
    SingleGroup(SingleGroupLayout),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}
impl DrawerLayout {
    pub fn known(&self) -> Option<LayoutKind>;
    pub fn tag(&self) -> Option<&str>;
}

#[macros::datum(authority = Drawer::ID, name = "metaDoc")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerMetaDoc {
    pub doc_id: DocId,
    pub extra: crate::datum::Extra,
}
impl DrawerMetaDoc {
    pub fn new(doc_id: DocId) -> Self;
}

#[macros::datum(authority = Drawer::ID, name = "roster")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DrawerRoster {
    pub empty: Option<bool>,
    pub extra: crate::datum::Extra,
}
impl DrawerRoster {
    pub fn inline() -> Self;
}

#[macros::datum(authority = Drawer::ID, name = "rosterShard")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerRosterShard {
    pub empty: Option<bool>,
    pub extra: crate::datum::Extra,
}
impl DrawerRosterShard {
    pub fn link() -> Self;
}

#[macros::datum(authority = Drawer::ID, name = "successor")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerSuccessor {
    pub drawer_id: DocId,
    pub extra: crate::datum::Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EntryAccess {
    Relay,
    Read,
    Write,
    Admin,
    #[datum(other)]
    Unknown(String),
}
impl EntryAccess {
    pub fn known(&self) -> Option<DrawerAccess>;
    pub fn as_str(&self) -> &str;
}
impl From<DrawerAccess> for EntryAccess;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupKey(pub [u8; 32]);
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for GroupKey;
impl FromStr for GroupKey;
impl Serialize for GroupKey;
impl fmt::Debug for GroupKey;
impl fmt::Display for GroupKey;
impl<'de> Deserialize<'de> for GroupKey;

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub struct InvalidGroupKey(pub String);

#[macros::datum(authority = Drawer::ID, name = "knownEntry")]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KnownDrawerEntry {
    pub mirror: Option<bool>,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LayoutKind {
    SelfDoc,
    SingleGroup,
}
impl LayoutKind {
    pub const ALL: [LayoutKind; 2] = _;
    pub fn tag(self) -> &'static str;
    pub fn has_groups(self) -> bool;
}
impl FromStr for LayoutKind;
impl Serialize for LayoutKind;
impl fmt::Display for LayoutKind;
impl<'de> Deserialize<'de> for LayoutKind;

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum MetaRoot {
    Public,
    Sensitive,
}
impl MetaRoot {
    pub const ALL: [MetaRoot; 2] = _;
    pub fn as_str(self) -> &'static str;
}
impl FromStr for MetaRoot;
impl fmt::Display for MetaRoot;

#[macros::datum(authority = Drawer::ID, name = "selfDoc")]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelfDocLayout {
    pub empty: Option<bool>,
    pub extra: crate::datum::Extra,
}

#[macros::datum(authority = Drawer::ID, name = "singleGroup")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SingleGroupLayout {
    pub meta_group: GroupKey,
    pub docs_group: GroupKey,
    pub sensitive_group: GroupKey,
    pub sensitive_root: DocId,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub struct UnknownDrawerAccess(pub String);

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub struct UnknownLayoutTag(pub String);

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub struct UnknownMetaRoot(pub String);
```

## big_cabinet_core::drawer::entries

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AddEntry {
    pub command: CommandId,
    pub drawer: DrawerId,
    pub item: Item,
    pub share: Share,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Added {
    pub entry: Entry,
    pub share: Option<ShareId>,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum Can {
    None,
    Read,
    Edit,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    Put(PutChange),
    Gone(GoneChange),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}
impl Change {
    pub fn put(entry: Entry) -> Self;
    pub fn gone(item: Item) -> Self;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateDoc {
    pub command: CommandId,
    pub drawer: DrawerId,
    pub datums: BTreeMap<DatumKey, Json>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Created {
    pub doc: DocId,
    pub heads: Vec<ChangeHash>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DenyAction {
    Curate,
    Share,
}
impl DenyAction {
    pub fn as_str(self) -> &'static str;
}
impl fmt::Display for DenyAction;

#[macros::datum(authority = MEMBER_AUTHORITY, name = "docItem")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocItem {
    pub doc: DocId,
    pub extra: crate::datum::Extra,
}

#[macros::datum(authority = MEMBER_AUTHORITY, name = "drawerItem")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerItem {
    pub drawer: DrawerId,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    pub item: Item,
    pub you_can: Can,
    pub origin: EntryKind,
    pub added_by: Option<MemberId>,
}
impl crate::datum::DatumShape for Entry;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum EntryError {
    NotFound,
    Denied { action: DenyAction },
    Unavailable,
    SharedButNotAdded { share: ShareId },
    CommandReused { command: CommandId },
    CommandInFlight { command: CommandId },
    Invalid,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EntryPage {
    pub changes: Vec<Change>,
    pub through: u64,
    pub caught_up: bool,
    pub complete: bool,
}

#[macros::datum(authority = MEMBER_AUTHORITY, name = "goneChange")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GoneChange {
    pub item: Item,
    pub extra: crate::datum::Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Item {
    Doc(DocItem),
    Drawer(DrawerItem),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}
impl Item {
    pub fn doc(doc: DocId) -> Self;
    pub fn drawer(drawer: DrawerId) -> Self;
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum Level {
    Read,
    Edit,
}
impl crate::datum::DatumShape for Level;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListEntries {
    pub drawer: DrawerId,
    pub after: u64,
    pub limit: u32,
    pub hold_ms: u32,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub struct MemberId(pub GroupKey);
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for MemberId;
impl FromStr for MemberId;
impl fmt::Display for MemberId;

#[macros::datum(authority = MEMBER_AUTHORITY, name = "noShare")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoShare {
    pub empty: Option<bool>,
    pub extra: crate::datum::Extra,
}
impl NoShare {
    pub fn new() -> Self;
}
impl Default for NoShare;

#[macros::datum(authority = MEMBER_AUTHORITY, name = "putChange")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PutChange {
    pub entry: Entry,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RemoveEntry {
    pub command: CommandId,
    pub drawer: DrawerId,
    pub item: Item,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Removed {
    pub drawer_still_has: Can,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Share {
    None(NoShare),
    Grant(ShareGrant),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}
impl Share {
    pub fn none() -> Self;
    pub fn grant(level: Level, through: DrawerId) -> Self;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareDoc {
    pub command: CommandId,
    pub doc: DocId,
    pub with: MemberId,
    pub level: Level,
    pub through: DrawerId,
}

#[macros::datum(authority = MEMBER_AUTHORITY, name = "shareGrant")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareGrant {
    pub level: Level,
    pub through: DrawerId,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct ShareId(_);
impl ShareId {
    pub const MAX_BYTES: usize = 256;
    pub fn as_str(&self) -> &str;
}
impl TryFrom<String> for ShareId;
impl fmt::Display for ShareId;
impl<'de> Deserialize<'de> for ShareId;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shared {
    pub share: ShareId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unshare {
    pub command: CommandId,
    pub share: ShareId,
}
```

## big_cabinet_core::drawer::node

```rust
pub const MAIN_INVENTORY: &str = "main";

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DocKind {
    Owned,
    Shared,
    Reshared,
    Included,
    #[datum(other)]
    Unknown(String),
}
impl DocKind {
    pub fn everything() -> Vec<DocKind>;
}

#[macros::datum(authority = Drawer::ID, name = "descriptor")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DrawerDescriptor {
    pub drawer: GroupKey,
    pub roles: Vec<RoleEntry>,
    pub accepts: Vec<DocKind>,
    pub realm_default: bool,
    pub manager_meta: DocId,
    pub inventories: Vec<InventoryEntry>,
    pub member_list: DocId,
    pub roster: Option<DocId>,
    pub sensitive_meta: Option<DocId>,
    pub extra: crate::datum::Extra,
}
impl DrawerDescriptor {
    pub fn drawer_id(&self) -> DrawerId;
    pub fn role(&self, role: &RoleKind) -> Option<GroupKey>;
    pub fn inventory(&self, name: &str) -> Option<&DocId>;
    pub fn accepts(&self, kind: &DocKind) -> bool;
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DrawerId(_);
impl DrawerId {
    pub fn new(node: GroupKey) -> Self;
    pub fn node(&self) -> GroupKey;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for DrawerId;
impl From<GroupKey> for DrawerId;
impl FromStr for DrawerId;
impl Serialize for DrawerId;
impl fmt::Debug for DrawerId;
impl fmt::Display for DrawerId;
impl<'de> Deserialize<'de> for DrawerId;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DrawerRef {
    pub drawer: DrawerId,
    pub descriptor: DocId,
}
impl crate::datum::DatumShape for DrawerRef;

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InventoryEntry {
    pub name: String,
    pub doc: DocId,
    pub extra: crate::datum::Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoleEntry {
    pub role: RoleKind,
    pub node: GroupKey,
    pub extra: crate::datum::Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RoleKind {
    Owners,
    MemberManagers,
    Members,
    Curators,
    Relays,
    Shared,
    Meta,
    ManagerMeta,
    Sensitive,
    Links,
    Delisted,
    #[datum(other)]
    Unknown(String),
}
impl RoleKind {
    pub const FOUNDING: [RoleKind; 10] = _;
}
```

## big_cabinet_core::drawer::service

```rust
pub use invites::DrawerInvites;
pub use invites::InviteAction;
pub use invites::InviteAdmissionView;
pub use invites::InviteBidView;
pub use invites::InvitePreview;
pub use invites::InviteView;
pub use invites::IssueInvite;
pub use invites::IssuedInvite;
pub use invites::ListInvites;
pub use invites::ListSubmittedBids;
pub use invites::ManageInvite;
pub use invites::OpenInvite;
pub use invites::OpenedInvite;
pub use invites::SubmitInviteBid;
pub use invites::SubmittedBidState;
pub use invites::SubmittedBidView;
pub use invites::SubmittedBids;
pub use invites::SubmittedInviteBid;
pub use profiles::ChangeProfile;
pub use profiles::DescribeProfile;
pub use profiles::DescribedProfile;
pub use profiles::FetchProfile;
pub use profiles::FetchedProfile;
pub use profiles::OwnProfile;
pub use profiles::PresentProfile;
pub use profiles::PresentedAs;
pub use profiles::ProfileFetch;
pub use super::entries::AddEntry;
pub use super::entries::Added;
pub use super::entries::CreateDoc;
pub use super::entries::Created;
pub use super::entries::EntryError;
pub use super::entries::EntryPage;
pub use super::entries::ListEntries;
pub use super::entries::RemoveEntry;
pub use super::entries::Removed;
pub use super::entries::ShareId;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddInventory {
    pub capability: CapId,
    pub drawer: DrawerId,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddedInventory {
    pub doc: DocId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeLinks {
    pub capability: CapId,
    pub drawer: DrawerId,
    pub change: LinkChange,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeListing {
    pub capability: CapId,
    pub drawer: DrawerId,
    pub change: ListingChange,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeMembers {
    pub capability: CapId,
    pub drawer: DrawerId,
    pub change: MemberChange,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeText {
    pub capability: CapId,
    pub drawer: DrawerId,
    pub title: Option<String>,
    pub description: Option<String>,
    pub sensitive: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentRole {
    MemberRead,
    MemberEdit,
    Curator,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateDrawer {
    pub command: crate::doc::CommandId,
    pub capability: Option<CapId>,
    pub accepts: Option<Vec<DocKind>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefaultDrawer {
    pub capability: Option<CapId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeDrawer {
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DismissDrawer {
    pub capability: CapId,
    pub drawer: DrawerId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DrawerHandle {
    pub drawer: DrawerId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerMembers {
    pub drawer: DrawerId,
    pub you: PrincipalKey,
    pub members: Vec<MemberEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerMetadata {
    pub drawer: DrawerId,
    pub title: Option<String>,
    pub description: Option<String>,
    pub accepts: Vec<DocKind>,
    pub realm_default: bool,
    pub system: bool,
    pub managed_links: bool,
    pub inventories: Vec<InventoryMetadata>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerViews {
    pub drawers: Vec<DrawerView>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum DrawersError {
    Context(ContextError),
    Denied,
    AuthorityUnavailable,
    CommandReused { command: crate::doc::CommandId },
    CommandInFlight { command: crate::doc::CommandId },
    NotListed { doc: DocId },
    OperationUnavailable,
    SystemDrawer,
    UnknownDrawer(DrawerId),
    InvalidKey(PrincipalKey),
    NotAMember(PrincipalKey),
    InvalidDoc(DocId),
    InvalidInviteLink,
    InviteNotFound,
    InviteClosed,
    InviteExpired,
    DuplicateInviteBid,
    AmbiguousInviteBid,
    HostingUnavailable,
    SharedButNotAdded { share: ShareId },
    InvalidRequest,
    Failed,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostScope {
    pub drawers: BTreeMap<DrawerId, DrawerAccess>,
    pub create: bool,
    pub drawer_steward: bool,
}
impl HostScope {
    pub fn is_within(&self, wider: &HostScope) -> bool;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryMetadata {
    pub name: String,
    pub doc: DocId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LinkChange {
    EnableManagedLinks,
    Include { parent: DrawerId, level: MemberLevel, mode: LinkMode },
    Cut { parent: DrawerId, mode: LinkMode },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LinkMode {
    Personal,
    Managed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListDrawers {
    pub capability: Option<CapId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListMembers {
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ListingChange {
    Delist { doc: DocId },
    DismissLapsed { doc: DocId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MemberChange {
    AddMember { who: PrincipalKey, level: MemberLevel },
    InviteProvisionally { who: PrincipalKey, level: MemberLevel },
    RemoveMember { who: PrincipalKey },
    SetRole { who: PrincipalKey, role: ContentRole },
    AddCurator { who: PrincipalKey },
    RemoveCurator { who: PrincipalKey },
    AddMemberManager { who: PrincipalKey },
    RemoveMemberManager { who: PrincipalKey },
    AddRelay { who: PrincipalKey },
    RemoveRelay { who: PrincipalKey },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberEntry {
    pub proxy: PrincipalKey,
    pub role: crate::anchoring::MemberRole,
    pub standing: MemberStanding,
    pub removed_at: Option<jiff::Timestamp>,
    pub profile_ref: Option<String>,
    pub display_name: Option<String>,
    pub verification: VerificationStatus,
    pub identity_ref: Option<String>,
    pub identity_did: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MemberStanding {
    Owner,
    MemberManager,
    Curator,
    MemberEdit,
    MemberRead,
    Relay,
    None,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintHostCapability {
    pub capability: Option<CapId>,
    pub scope: HostScope,
    pub rights: Rights,
    pub subject: Option<Uuid7>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrepareAdmission {
    pub capability: Option<CapId>,
    pub drawer: DrawerRef,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedAdmission {
    pub group: GroupKey,
    pub card: String,
    pub proof: Vec<String>,
}

pub type PrincipalKey = GroupKey;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutDoc {
    pub capability: CapId,
    pub request: AddDoc,
}
```

## big_cabinet_core::drawer::service::invites

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DrawerInvites {
    pub invites: Vec<InviteView>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InviteAction {
    AdmitBid {
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
        grant_role: Option<KnownInviteGrantRole>,
    },
    RejectBid { invite_drawer: DrawerId, invite_realm: DrawerId },
    Close { invite_drawer: DrawerId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InviteAdmissionView {
    pub invite_realm: DrawerId,
    pub offered_group: GroupKey,
    pub profile_doc: Option<DocId>,
    pub display_name: Option<String>,
    pub status: InviteAdmissionStatus,
    pub decided_by: Option<GroupKey>,
    pub decided_at: Option<Timestamp>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InviteBidView {
    pub invite_realm: DrawerId,
    pub offered_group: GroupKey,
    pub display_name: Option<String>,
    pub verification: VerificationStatus,
    pub identity: Option<Identity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvitePreview {
    pub kind: InviteKind,
    pub status: InviteDocStatus,
    pub notice: InviteNotice,
    pub expires_at: Option<Timestamp>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InviteView {
    pub invite_drawer: DrawerId,
    pub kind: InviteKind,
    pub grant_role: InviteGrantRole,
    pub status: InviteRecordStatus,
    pub created_by: GroupKey,
    pub created_at: Timestamp,
    pub expires_at: Option<Timestamp>,
    pub admitted_count: u64,
    pub pending_bids: Vec<InviteBidView>,
    pub admissions: Vec<InviteAdmissionView>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueInvite {
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
    pub grant_role: KnownInviteGrantRole,
    pub notice: InviteNotice,
    pub expires_at: Option<Timestamp>,
    pub base_url: Option<String>,
    pub host: Option<NodeTicket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssuedInvite {
    pub invite_drawer: DrawerId,
    pub invite_link: String,
    pub invite_url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListInvites {
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListSubmittedBids {
    pub capability: Option<CapId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManageInvite {
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
    pub action: InviteAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenInvite {
    pub capability: Option<CapId>,
    pub invite_link: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenedInvite {
    pub invite_drawer: DrawerId,
    pub invite: InvitePreview,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubmitInviteBid {
    pub capability: Option<CapId>,
    pub invite_link: String,
    pub present_profile: bool,
    pub display_name: Option<String>,
    pub identity: Option<Identity>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubmittedBidState {
    Waiting,
    Expired,
    Joined { drawer: DrawerId },
    AlreadyHeld { drawer: DrawerId },
    Invalid,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubmittedBidView {
    pub offered_group: GroupKey,
    pub invite_drawer: DrawerId,
    pub notice: InviteNotice,
    pub submitted_at: Timestamp,
    pub expires_at: Option<Timestamp>,
    pub state: SubmittedBidState,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubmittedBids {
    pub bids: Vec<SubmittedBidView>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmittedInviteBid {
    pub invite_drawer: DrawerId,
    pub invite_realm: DrawerId,
    pub offered_group: GroupKey,
}
```

## big_cabinet_core::drawer::service::profiles

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeProfile {
    pub capability: Option<CapId>,
    pub display_name: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeProfile {
    pub capability: Option<CapId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribedProfile {
    pub profile: Option<OwnProfile>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchProfile {
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
    pub proxy: PrincipalKey,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchedProfile {
    pub outcome: ProfileFetch,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnProfile {
    pub did: String,
    pub doc: DocId,
    pub display_name: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresentProfile {
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
    pub present: PresentedAs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PresentedAs {
    OwnProfile,
    Stated { display_name: String },
    Nobody,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ProfileFetch {
    NotPresented,
    Held,
    Invalid,
    NoRoute,
    TimedOut,
    Unreachable,
}
```

## big_cabinet_core::drawer::views

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddDoc {
    pub drawer: DrawerId,
    pub doc: DocId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddedDoc {
    pub doc: DocId,
    pub kind: EntryKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerView {
    pub drawer: DrawerId,
    pub title: Option<String>,
    pub standing: Standing,
    pub permitted: Permitted,
    pub realm_default: bool,
    pub system: bool,
    pub docs: Vec<ListedDoc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryKind {
    Owned,
    Shared,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryState {
    Listed,
    Delisted,
    Lapsed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListedDoc {
    pub doc: DocId,
    pub kind: EntryKind,
    pub state: EntryState,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum MemberLevel {
    Read,
    Edit,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Permitted {
    pub edit: bool,
    pub publish: bool,
    pub grant: Vec<KnownInviteGrantRole>,
    pub remove: Vec<KnownInviteGrantRole>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Standing {
    Owner,
    Member { level: MemberLevel },
    Relay,
    Lapsed,
}
```

## big_cabinet_core::invite

```rust
pub use link::InviteLink;
pub use link::InviteLinkError;
pub use link::InviteLinkV1;
pub use link::SecretBytes;

pub const DRAWER_INVITE_DOMAIN: &[u8] = b"drawer-invite";
pub const PAIRING_INVITE_DOMAIN: &[u8] = b"pairing-invite";

#[macros::datum(authority = "org.example.daybook", name = "invite")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Invite {
    pub kind: InviteKind,
    pub status: InviteDocStatus,
    pub notice: InviteNotice,
    pub usher: DatumReference,
    pub inbox_group: Option<GroupKey>,
    pub bid_at: Vec<DatumReference>,
    pub collect_at: Vec<DatumReference>,
    pub expires_at: Option<Timestamp>,
    pub nonce: String,
    pub target_commitment: String,
    pub extra: crate::datum::Extra,
}

#[macros::datum(authority = Invite::ID, name = "admission")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InviteAdmission {
    pub invite_drawer: GroupKey,
    pub invite_realm: GroupKey,
    pub invite_realm_descriptor: DocId,
    pub bid_doc: DocId,
    pub offered_group: GroupKey,
    pub profile_doc: Option<DocId>,
    pub device_card: String,
    pub proof: Vec<String>,
    pub display_name: Option<String>,
    pub status: InviteAdmissionStatus,
    pub decided_by: Option<GroupKey>,
    pub decided_at: Option<Timestamp>,
    pub extra: crate::datum::Extra,
}
impl InviteAdmission {
    pub fn invite_realm_ref(&self) -> DrawerRef;
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteAdmissionStatus {
    Pending,
    Admitted,
    Rejected,
    #[datum(other)]
    Unknown(String),
}
impl InviteAdmissionStatus {
    pub fn known(&self) -> Option<KnownInviteAdmissionStatus>;
    pub fn as_str(&self) -> &str;
}
impl From<KnownInviteAdmissionStatus> for InviteAdmissionStatus;

#[macros::datum(authority = Invite::ID, name = "bid")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InviteBid {
    pub kind: InviteKind,
    pub offered_group: GroupKey,
    pub proof: Vec<String>,
    pub node: DatumReference,
    pub profile: Option<DatumReference>,
    pub identity: Option<DatumReference>,
    pub expires_at: Option<Timestamp>,
    pub extra: crate::datum::Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InviteBootstrap {
    pub via: DatumReference,
    pub contact_card: String,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InviteCodecError {
    InvalidBase64Url,
    InvalidLength32 { actual: usize },
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteDocStatus {
    Open,
    Closed,
    #[datum(other)]
    Unknown(String),
}
impl InviteDocStatus {
    pub fn known(&self) -> Option<KnownInviteDocStatus>;
    pub fn as_str(&self) -> &str;
}
impl From<KnownInviteDocStatus> for InviteDocStatus;

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteGrantRole {
    MemberRead,
    MemberEdit,
    Curator,
    MemberManager,
    Relay,
    #[datum(other)]
    Unknown(String),
}
impl InviteGrantRole {
    pub fn known(&self) -> Option<KnownInviteGrantRole>;
    pub fn as_str(&self) -> &str;
}
impl From<KnownInviteGrantRole> for InviteGrantRole;

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteKind {
    DrawerInvite,
    PairingInvite,
    #[datum(other)]
    Unknown(String),
}
impl InviteKind {
    pub fn known(&self) -> Option<KnownInviteKind>;
    pub fn as_str(&self) -> &str;
}
impl From<KnownInviteKind> for InviteKind;

#[macros::datum]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InviteNotice {
    pub title: Option<String>,
    pub summary: Option<String>,
    pub extra: crate::datum::Extra,
}

#[macros::datum(authority = Invite::ID, name = "record")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InviteRecord {
    pub invite_drawer: GroupKey,
    pub invite_descriptor: DocId,
    pub invite_doc: DocId,
    pub kind: InviteKind,
    pub grant_role: InviteGrantRole,
    pub status: InviteRecordStatus,
    pub created_by: GroupKey,
    pub created_at: Timestamp,
    pub expires_at: Option<Timestamp>,
    pub nonce: String,
    pub target_commitment: String,
    pub usher_bundle: String,
    pub owner_group: GroupKey,
    pub owner_steward_bundle: String,
    pub owner_device_bundle: String,
    pub reader_id: GroupKey,
    pub bootstrap: Option<InviteBootstrap>,
    pub extra: crate::datum::Extra,
}
impl InviteRecord {
    pub fn invite_drawer_ref(&self) -> DrawerRef;
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteRecordStatus {
    Open,
    Closed,
    Expired,
    #[datum(other)]
    Unknown(String),
}
impl InviteRecordStatus {
    pub fn known(&self) -> Option<KnownInviteRecordStatus>;
    pub fn as_str(&self) -> &str;
}
impl From<KnownInviteRecordStatus> for InviteRecordStatus;

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum KnownInviteAdmissionStatus {
    Pending,
    Admitted,
    Rejected,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum KnownInviteDocStatus {
    Open,
    Closed,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum KnownInviteGrantRole {
    MemberRead,
    MemberEdit,
    Curator,
    MemberManager,
    Relay,
}
impl KnownInviteGrantRole {
    pub const ALL: [Self; 5] = _;
    pub fn as_str(self) -> &'static str;
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum KnownInviteKind {
    DrawerInvite,
    PairingInvite,
}
impl KnownInviteKind {
    pub const ALL: [Self; 2] = _;
    pub fn as_str(self) -> &'static str;
    pub fn link_kind(self) -> &'static str;
    pub fn from_link_kind(kind: &str) -> Option<Self>;
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum KnownInviteRecordStatus {
    Open,
    Closed,
    Expired,
}

pub fn decode_b64url(encoded: &str) -> Result<Vec<u8>, InviteCodecError>;
pub fn decode_b64url_32(encoded: &str) -> Result<[u8; 32], InviteCodecError>;
pub fn drawer_invite_commitment(drawer: DrawerId, nonce: &[u8; 32]) -> [u8; 32];
pub fn encode_b64url(bytes: &[u8]) -> String;
pub fn pairing_invite_commitment(target_group: GroupKey, nonce: &[u8; 32]) -> [u8; 32];
```

## big_cabinet_core::invite::link

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InviteLink {
    V1(InviteLinkV1),
}
impl InviteLink {
    pub fn to_bytes(&self) -> SecretBytes;
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, InviteLinkError>;
    pub fn encode_bare(&self) -> String;
    pub fn encode_url(&self, base_url: &str) -> String;
    pub fn parse(input: &str) -> Result<Self, InviteLinkError>;
}
impl From<InviteLinkV1> for InviteLink;
impl FromStr for InviteLink;
impl fmt::Display for InviteLink;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InviteLinkError {
    Empty,
    InvalidMultibase,
    InvalidBase64Url,
    UnsupportedVersion(u8),
    MalformedEnvelope,
    InvalidAddress(InvalidDnodeAddress),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InviteLinkV1 {
    pub kind: String,
    pub invite_drawer: DrawerRef,
    pub invite_doc: DocId,
    pub reader_bundle: SecretBytes,
    pub addresses: Vec<DnodeAddress>,
    pub node_card: Vec<u8>,
    pub expires_at_ms: Option<u64>,
}

#[derive(Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SecretBytes(_);
impl SecretBytes {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self;
    pub fn as_slice(&self) -> &[u8];
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for SecretBytes;
impl AsRef<[u8]> for SecretBytes;
impl Drop for SecretBytes;
impl From<&[u8]> for SecretBytes;
impl From<Vec<u8>> for SecretBytes;
impl fmt::Debug for SecretBytes;
```

## big_cabinet_core::profile

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DidKey(_);
impl DidKey {
    pub fn new(public_key: [u8; 32]) -> Result<Self, DidKeyError>;
    pub fn public_key(&self) -> &[u8; 32];
}
impl FromStr for DidKey;
impl fmt::Display for DidKey;

#[macros::datum(authority = Profile::ID)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DidKeyAttestation {
    pub did: String,
    pub subject: DatumReference,
    pub signature: String,
    pub extra: crate::datum::Extra,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DidKeyError {
    Method,
    Encoding,
    Multicodec,
    Length,
    Point,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityScope {
    Bid { target_commitment: [u8; 32], offered_group: GroupKey },
    Member { drawer: DrawerId, proxy: GroupKey },
}
impl IdentityScope {
    pub fn proven_by(&self, identity: &Identity) -> bool;
    pub fn message(&self, did: &DidKey) -> Vec<u8>;
}

#[macros::datum(authority = "org.example.daybook", name = "profile")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Profile {
    pub display_name: Option<String>,
    pub attestation: Option<ProfileAttestation>,
    pub extra: crate::datum::Extra,
}
impl Profile {
    pub fn verify(
        &self,
        doc: &DocId,
        proxy: Option<ProxyClaim<'_>>,
    ) -> VerificationStatus;
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum ProfileAttestation {
    DidKey(DidKeyAttestation),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}

#[derive(Debug, Clone, Copy)]
pub struct ProxyClaim<'a> {
    pub identity: &'a Identity,
    pub scope: IdentityScope,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum VerificationStatus {
    Verified,
    ProfileOnly,
    Claimed,
    Invalid,
    Unavailable,
    NotPresented,
}

pub fn attestation_message(did: &DidKey, doc: &DocId) -> Vec<u8>;
pub fn attestation_subject(doc: &DocId) -> DatumReference;
```

## big_cabinet_core::query

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Anchor {
    Drawer { drawer_id: DocId, at_least: DrawerAccess },
    Doc { doc_id: DocId },
}
impl Anchor {
    pub fn drawer_id(&self) -> Option<&DocId>;
    pub fn doc_id(&self) -> Option<&DocId>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DatumSelection {
    All,
    Of { tags: BTreeSet<DatumTag>, keys: BTreeSet<DatumKey> },
}
impl DatumSelection {
    pub fn tags(&self) -> Option<&BTreeSet<DatumTag>>;
    pub fn selects(&self, datum_key: &DatumKey) -> bool;
}

pub trait IndexFacts {
    fn has_key(&self, doc_id: &DocId, key: &DatumKey) -> bool;
    fn has_tag(&self, doc_id: &DocId, tag: &DatumTag) -> bool;
    fn listed_in(&self, drawer_id: &DocId, doc_id: &DocId, transitive: bool) -> bool;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Predicate {
    HasTag { tag: DatumTag },
    HasKey { key: DatumKey },
    IsDoc { doc_id: DocId },
    InDrawer { drawer_id: DocId, transitive: bool, at_least: DrawerAccess },
    HasReferenceTo { target_tag: DatumTag, target_doc: Option<DocId> },
    And { clauses: Vec<Predicate> },
    Or { clauses: Vec<Predicate> },
    Not { inner: Box<Predicate> },
}
impl Predicate {
    pub fn anchors(&self) -> Result<Vec<Anchor>, PredicateError>;
    pub fn sole_doc(&self) -> Option<&DocId>;
    pub fn matches(&self, facts: &impl IndexFacts, doc_id: &DocId) -> bool;
    pub fn tags(&self) -> BTreeSet<DatumTag>;
    pub fn uses_reference_edges(&self) -> bool;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum PredicateError {
    BelowRead { drawer_id: DocId },
    UnboundedNegation,
}
```

## big_cabinet_core::query::conformance

`#[cfg(any(test, feature = "test-support"))]`

```rust
pub const BLOB: &str = "org.example.blob";
pub const NOTE: &str = "org.example.note";

pub struct Fixture {
    pub entries: Vec<(DocId, DatumKey)>,
    pub rosters: BTreeMap<DocId, BTreeSet<DocId>>,
    pub children: BTreeMap<DocId, BTreeSet<DocId>>,
}
impl Fixture {
    pub fn new() -> Self;
    pub fn universe(&self) -> BTreeSet<DocId>;
}
impl Default for Fixture;
impl IndexFacts for Fixture;

pub fn cases() -> Vec<(&'static str, Predicate, BTreeSet<DocId>)>;
pub fn doc(byte: u8) -> DocId;
```

## big_cabinet_core::reference

```rust
pub const CANONICAL_REFERENCE_UNICODE_VERSION: (u64, u64, u64) = _;
pub const DATUM_LOCATION: &str = "org.example.daybook.defs#datumLocation";
pub const DATUM_PIN: &str = "org.example.daybook.defs#datumPin";
pub const DATUM_REF: &str = "org.example.daybook.defs#datumRef";
pub const DEFS_NSID: &str = "org.example.daybook.defs";
pub const LEXICON_REF: &str = "x-lexicon-ref";
pub const REFERENCE_SCHEME: &str = "dtxt";
pub const SELF_DOC: &str = "self";

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ActorUrl { /* private fields */ }
impl ActorUrl {
    pub fn new(
        node_key: MultibaseKey,
        path: impl Into<String>,
    ) -> Result<Self, ReferenceError>;
    pub fn node_key(&self) -> &MultibaseKey;
    pub fn path(&self) -> &str;
    pub fn parse(value: &str) -> Result<Self, ReferenceError>;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for ActorUrl;
impl FromStr for ActorUrl;
impl Serialize for ActorUrl;
impl fmt::Display for ActorUrl;
impl<'de> Deserialize<'de> for ActorUrl;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DatumKey { /* private fields */ }
impl DatumKey {
    pub fn new(
        tag: impl Into<String>,
        slot: impl Into<Vec<u8>>,
    ) -> Result<Self, ReferenceError>;
    pub fn from_text(
        tag: impl Into<String>,
        slot: impl Into<String>,
    ) -> Result<Self, ReferenceError>;
    pub fn tag(&self) -> &DatumTag;
    pub fn slot_bytes(&self) -> &[u8];
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for DatumKey;
impl FromStr for DatumKey;
impl Serialize for DatumKey;
impl fmt::Display for DatumKey;
impl<'de> Deserialize<'de> for DatumKey;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatumPin { /* private fields */ }
impl DatumPin {
    pub fn new(location: Location) -> Self;
    pub fn location(&self) -> &Location;
    pub fn into_location(self) -> Location;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for DatumPin;
impl Serialize for DatumPin;
impl<'de> Deserialize<'de> for DatumPin;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DatumReference { /* private fields */ }
impl DatumReference {
    pub fn new(document: ReferenceDocId, key: DatumKey) -> Self;
    pub fn pinned(mut self, heads: impl IntoIterator<Item = ChangeHash>) -> Self;
    pub fn document(&self) -> &ReferenceDocId;
    pub fn key(&self) -> &DatumKey;
    pub fn heads(&self) -> &[ChangeHash];
    pub fn parse(value: &str) -> Result<Self, ReferenceError>;
    pub fn parse_stored(value: &str) -> Result<Self, ReferenceError>;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for DatumReference;
impl FromStr for DatumReference;
impl Serialize for DatumReference;
impl fmt::Display for DatumReference;
impl<'de> Deserialize<'de> for DatumReference;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DatumTag(_);
impl DatumTag {
    pub fn new(value: impl Into<String>) -> Result<Self, ReferenceError>;
    pub fn as_str(&self) -> &str;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for DatumTag;
impl Serialize for DatumTag;
impl fmt::Display for DatumTag;
impl<'de> Deserialize<'de> for DatumTag;

pub type DocId = ObjKey;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Location { /* private fields */ }
impl Location {
    pub fn new(
        reference: DatumReference,
        fragment: Option<String>,
    ) -> Result<Self, ReferenceError>;
    pub fn reference(&self) -> &DatumReference;
    pub fn fragment(&self) -> Option<&str>;
    pub fn into_reference(self) -> DatumReference;
    pub fn parse_stored(value: &str) -> Result<Self, ReferenceError>;
    pub fn parse(value: &str) -> Result<Self, ReferenceError>;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for Location;
impl FromStr for Location;
impl Serialize for Location;
impl fmt::Display for Location;
impl<'de> Deserialize<'de> for Location;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ReferenceDocId {
    Concrete(DocId),
    SelfDoc,
}
impl ReferenceDocId {
    pub fn resolve(&self, containing_document: &DocId) -> DocId;
}
impl Serialize for ReferenceDocId;
impl<'de> Deserialize<'de> for ReferenceDocId;

#[derive(Debug, thiserror::Error)]
pub enum ReferenceError {
    InvalidReference(String),
    WrongScheme(String),
    UnexpectedKind { expected: String, found: String },
    FragmentNotAllowed,
    QueryOrFragmentNotAllowed,
    UnsupportedQuery(String),
    EmptyHeads,
    InvalidHead(String),
    PinInStoredReference,
    EmptyPin,
    InvalidFragment(String),
    MissingDoc,
    MissingDatumKey,
    EmptyDatumTag,
    InvalidDatumTag(String),
    InvalidPercentEscape,
    InvalidGoEscape,
    InvalidUtf8,
    InvalidDocId(String),
    InvalidActorKey(String),
    InvalidActorPath(String),
}

pub fn defs_lexicon() -> serde_json::Value;
pub fn head_text(head: &ChangeHash) -> String;
pub fn node_type_libraries() -> &'static [serde_json::Value];
pub fn parse_head(value: &str) -> Result<ChangeHash, ReferenceError>;
```

## big_cabinet_core::reference::head_list

```rust
pub fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<ChangeHash>, D::Error>;
pub fn serialize<S: Serializer>(
    heads: &[ChangeHash],
    serializer: S,
) -> Result<S::Ok, S::Error>;
```

## big_cabinet_core::schema_compat

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compatibility {
    Compatible,
    Incompatible,
    NotEstablished,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatibilityOutcome {
    pub result: Compatibility,
    pub diagnostics: Vec<Diagnostic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatibilityReport {
    pub json: CompatibilityOutcome,
    pub native_storage: CompatibilityOutcome,
    pub lexicon: CompatibilityOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub path: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SchemaBundle {
    pub root: Value,
    pub definitions: BTreeMap<String, Value>,
}
impl SchemaBundle {
    pub fn new(root: Value) -> Self;
    pub fn with_definitions(
        root: Value,
        definitions: impl IntoIterator<Item = (String, Value)>,
    ) -> Self;
}

#[cfg(feature = "schemars")]
pub fn compare_datum_bundles(
    old: &crate::datum::Bundle<'_>,
    old_datum: &str,
    new: &crate::datum::Bundle<'_>,
    new_datum: &str,
) -> Option<CompatibilityReport>;
pub fn compare(old: &SchemaBundle, new: &SchemaBundle) -> CompatibilityReport;
pub fn compare_schemas(old: &Value, new: &Value) -> CompatibilityReport;
```

## big_cabinet_core::text

```rust
pub const DESCRIPTION: &str = "description";
pub const MAIN: &str = "main";
pub const PLAIN: &str = "text/plain";
pub const TITLE: &str = "title";

#[macros::datum(authority = "org.example.daybook", name = "text")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextDatum {
    pub mime: String,
    pub value: String,
    pub extra: crate::datum::Extra,
}
impl TextDatum {
    pub fn plain(value: impl Into<String>) -> Self;
}
```
