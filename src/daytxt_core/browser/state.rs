//! What the browser shows and what makes it change, as plain data: no node, no Dioxus, no clock.
//!
//! [`State::next`] takes one event and answers the state after it and what has to be done outside.
//! Everything asked of the node carries the generation it was asked under, and an answer whose
//! generation is not the current one changes nothing. That is the whole defence against an answer
//! that arrives after the reader has gone somewhere else, so no caller has to think of it.
//!
//! Where the reader *is* belongs to the shell's navigation stack. The state is told
//! ([`Event::Shown`]) and never moves the reader itself, except by asking the shell
//! ([`Effect::Show`]).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::rc::Rc;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::doc::ChangeHash;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::InviteBidView;
use big_cabinet_core::drawer::service::InviteView;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::MemberEntry;
use big_cabinet_core::drawer::service::MemberStanding;
use big_cabinet_core::drawer::service::OpenedInvite;
use big_cabinet_core::drawer::service::OwnProfile;
use big_cabinet_core::drawer::service::PrincipalKey;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::invite::InviteGrantRole;
use big_cabinet_core::invite::InviteRecordStatus;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::profile::VerificationStatus;
use daytxt_views::presentation::Layout;
use daytxt_views::presentation::RowText;
use serde_json::Value;

use crate::browser::BrowseError;
use crate::browser::Coverage;
use crate::browser::document::DocumentRead;
use crate::browser::document::main_note;
use crate::browser::document::note_text;
use crate::browser::document::note_value;
use crate::browser::route::Destination;

/// Something asked of the node.
#[derive(Clone, Debug, PartialEq)]
pub enum Load<T> {
    Loading,
    Ready(T),
    Failed(BrowseError),
}

impl<T> Load<T> {
    pub fn ready(&self) -> Option<&T> {
        match self {
            Self::Ready(value) => Some(value),
            Self::Loading | Self::Failed(_) => None,
        }
    }

    fn of(result: Result<T, BrowseError>) -> Self {
        match result {
            Ok(value) => Self::Ready(value),
            Err(error) => Self::Failed(error),
        }
    }
}

/// What the shell's stack has open in the browser.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Opened {
    /// The list of drawers alone.
    #[default]
    Nothing,
    /// A token the browser never handed out. Nothing is asked of the node for it.
    Unknown,
    At(Destination),
}

/// One note a drawer selects. The feed names the note and its version; the title is read after it.
#[derive(Clone, Debug, PartialEq)]
pub struct NoteRow {
    pub doc: DocId,
    pub key: DatumKey,
    pub version: DatumVersion,
    /// The first line of its text. `None` until it is read, and for a note that has no text.
    pub title: Option<Rc<str>>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Board {
    pub rows: Rc<[NoteRow]>,
    pub coverage: Coverage,
}

/// The drawer that is open and what is known of its notes.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenDrawer {
    generation: u64,
    pub drawer: DrawerId,
    pub board: Load<Board>,
}

/// The document or datum that is open.
#[derive(Clone, Debug, PartialEq)]
pub struct Page {
    generation: u64,
    pub at: Destination,
    pub content: Load<Rc<DocumentRead>>,
    /// Whether the node was asked and has not answered. What was read before stays meanwhile.
    reading: bool,
    /// The board moved while this was being read, so the answer may be old.
    overtaken: bool,
}

/// What a drawer's page lists.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Selection {
    #[default]
    Notes,
    /// Every document the drawer lists, whether or not this build can show what is in it.
    Documents,
    /// Who can open the drawer, and who is asking to.
    People,
}

impl Selection {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Notes => "notes",
            Self::Documents => "documents",
            Self::People => "people",
        }
    }

    /// The selection a tab's value names.
    pub fn from_str(value: &str) -> Self {
        [Self::Notes, Self::Documents, Self::People]
            .into_iter()
            .find(|selection| selection.as_str() == value)
            .expect("a tab's value is one of the selections")
    }
}

/// Which note a draft is of.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum DraftId {
    /// The new note [`Destination::NewNote`] names.
    New(u64),
    /// A draft stays with the drawer through which the note was opened, even when another
    /// drawer lists the same document.
    Note(DrawerId, DocId, DatumKey),
}

impl DraftId {
    fn is_open(&self, opened: &Opened) -> bool {
        match (self, opened) {
            (Self::New(number), Opened::At(Destination::NewNote { draft, .. })) => number == draft,
            (
                Self::Note(origin, document, slot),
                Opened::At(Destination::Datum {
                    drawer,
                    doc,
                    key,
                    pin: None,
                }),
            ) => origin == drawer && document == doc && slot == key,
            _ => false,
        }
    }
}

/// Text that is not saved. It is kept until it is saved or discarded, wherever the reader goes.
#[derive(Clone, Debug, PartialEq)]
pub struct Draft {
    pub drawer: DrawerId,
    pub text: String,
    /// The document it is written to. A new note has none until one is made for it; from then on
    /// every attempt writes there, so trying again never makes a second document.
    pub doc: Option<DocId>,
    key: DatumKey,
    /// The version of the note the draft began from: the save is refused if it is no longer that.
    base: DatumVersion,
    /// The stored note under the draft, whose other fields the save keeps.
    over: Option<Value>,
    pub saving: bool,
    pub problem: Option<BrowseError>,
}

/// Which tab of the context sheet is selected.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ContextTab {
    #[default]
    Details,
    Contents,
}

impl ContextTab {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Details => "details",
            Self::Contents => "contents",
        }
    }

    pub fn from_str(value: &str) -> Self {
        match value {
            "contents" => Self::Contents,
            _ => Self::Details,
        }
    }
}

/// Which sub-view inside the drawer's People tab is open.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum PeopleView {
    #[default]
    Overview,
    BidDetail {
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
    },
    MemberDetail {
        proxy: PrincipalKey,
    },
}

/// Manager-only invite observation for one drawer.
#[derive(Clone, Debug, PartialEq)]
pub enum InvitesLoad {
    Loading,
    Ready(Rc<[InviteView]>),
    /// The operator is not a manager of this drawer (normal for plain members).
    NotManager,
    Failed(BrowseError),
}

/// A pending join request flattened across a drawer's open invites.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingRequest {
    pub drawer: DrawerId,
    pub invite_drawer: DrawerId,
    pub grant_role: InviteGrantRole,
    /// Whether the caller may admit the bid at the invite's stated role.
    pub can_admit: bool,
    pub bid: InviteBidView,
}

/// Local UI state for the open drawer's People tab.
#[derive(Clone, Debug, PartialEq)]
pub struct PeopleUi {
    pub drawer: Option<DrawerId>,
    pub view: PeopleView,
    pub grant_role: KnownInviteGrantRole,
    pub invite_title: String,
    pub invite_note: String,
    /// Only this request can publish its link into the current sheet.
    pub creating_invite: Option<u64>,
    pub created_invite: Option<IssuedInvite>,
    pub copied_invite: bool,
    pub busy: bool,
    /// Whose profiles are being fetched.
    pub fetching: BTreeSet<PrincipalKey>,
    pub error: Option<BrowseError>,
}

impl Default for PeopleUi {
    fn default() -> Self {
        Self {
            drawer: None,
            view: PeopleView::Overview,
            // "Can edit" uses Curator so collaborators' owned notes are listed and carried by hosts.
            grant_role: KnownInviteGrantRole::Curator,
            invite_title: String::new(),
            invite_note: String::new(),
            creating_invite: None,
            created_invite: None,
            copied_invite: false,
            busy: false,
            fetching: BTreeSet::new(),
            error: None,
        }
    }
}

/// How a join request names whoever makes it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JoinAs {
    /// With this node's own profile, whose key signs for the request.
    #[default]
    Profile,
    /// With a name for this drawer alone, which nothing proves.
    Stated,
}

/// What a join request is sent with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Bidder {
    /// This node's own profile, given this name first if there is one.
    Profile {
        name: Option<String>,
    },
    Stated {
        name: Option<String>,
    },
}

/// Local UI state for the "Join a drawer" sheet.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct JoinDraft {
    pub link: String,
    pub opening: bool,
    pub preview: Option<Result<Box<OpenedInvite>, BrowseError>>,
    pub join_as: JoinAs,
    pub display_name: String,
    pub submitting: bool,
    pub submitted: Option<SubmittedInviteBid>,
    pub error: Option<BrowseError>,
}

#[derive(Clone, Debug)]
pub enum Event {
    Shown(Opened),
    /// Nothing of the browser is on screen any more.
    Left,
    Refresh,
    /// Show the context of the page that is open.
    ShowContext,
    SelectContextTab(ContextTab),
    DrawersListed {
        generation: u64,
        result: Result<Vec<DrawerView>, BrowseError>,
    },
    Board {
        generation: u64,
        board: Board,
    },
    /// The visit ended: it could not be opened, or the board can no longer be followed.
    VisitEnded {
        generation: u64,
        error: BrowseError,
    },
    Read {
        generation: u64,
        result: Result<Rc<DocumentRead>, BrowseError>,
    },
    Select(Selection),
    Arrange(Layout),
    CreateDrawer,
    DrawerCreated(Result<DrawerId, BrowseError>),
    /// Start editing the note that is open.
    Edit,
    Typed(DraftId, String),
    Save(DraftId),
    /// A document was made for a new note. The note is not written yet.
    DocumentMade(DraftId, DocId),
    Saved(DraftId, Result<(), BrowseError>),
    /// Save over the version that was found in place of the one the draft began from.
    Replace(DraftId),
    Discard(DraftId),
    /// Live member list snapshot for a drawer.
    MembersUpdated {
        drawer: DrawerId,
        result: Result<Vec<MemberEntry>, BrowseError>,
    },
    /// Live invites snapshot for a drawer.
    InvitesUpdated {
        drawer: DrawerId,
        result: Result<Vec<InviteView>, BrowseError>,
    },
    PeopleBack,
    /// Open the sheet that makes invite links for the open drawer and lists the ones it has.
    OpenInviteSheet,
    PeopleOpenBid {
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
    },
    PeopleOpenMember(PrincipalKey),
    /// Ask again for a profile that could not be read.
    FetchProfile {
        drawer: DrawerId,
        proxy: PrincipalKey,
    },
    ProfileFetched {
        proxy: PrincipalKey,
        result: Result<(), BrowseError>,
    },
    SetInviteRole(KnownInviteGrantRole),
    SetInviteTitle(String),
    SetInviteNote(String),
    CreateInvite {
        drawer: DrawerId,
    },
    InviteCreated(u64, Result<IssuedInvite, BrowseError>),
    CopyInviteLink,
    ManageInvite {
        drawer: DrawerId,
        action: InviteAction,
    },
    InviteManaged(Result<(), BrowseError>),
    RemoveMember {
        drawer: DrawerId,
        who: PrincipalKey,
        standing: MemberStanding,
    },
    MemberRemoved(Result<(), BrowseError>),
    DismissDrawer(DrawerId),
    DrawerDismissed(DrawerId, Result<(), BrowseError>),
    OpenJoinSheet,
    /// An invite link handed in at launch (e.g. from `/invite-unstable#u…`). Opens preview only.
    OpenInitialInvite(String),
    JoinLinkTyped(String),
    JoinNameTyped(String),
    JoinAs(JoinAs),
    /// This node's own profile, if it has one.
    ProfileLoaded(Result<Option<OwnProfile>, BrowseError>),
    PreviewInvite,
    InviteOpened {
        generation: u64,
        result: Result<Box<OpenedInvite>, BrowseError>,
    },
    SubmitJoinBid,
    JoinBidSubmitted(Result<SubmittedInviteBid, BrowseError>),
    ResetJoin,
    OpenRequestsSheet,
}

/// Something to do outside the state.
#[derive(Clone, Debug, PartialEq)]
pub enum Effect {
    ListDrawers {
        generation: u64,
    },
    /// Open `drawer` and follow its notes and members, ending the visit before it.
    Visit {
        generation: u64,
        drawer: DrawerId,
    },
    /// End the visit.
    Leave,
    Read {
        generation: u64,
        at: Destination,
    },
    CreateDrawer,
    /// Ask the shell to open a place.
    Show(Destination),
    /// Ask the shell to return to the drawers list.
    ShowList,
    /// Ask the shell to open the context sheet.
    ShowContext,
    /// Ask the shell to open the open drawer's "Invite someone" sheet.
    ShowInvite,
    /// Ask the shell to open the "Join a drawer" sheet.
    ShowJoin,
    /// Ask the shell to open the cross-drawer "Join requests" sheet.
    ShowRequests,
    /// Reconcile which drawers have live invite watches running.
    WatchInvites(Vec<DrawerId>),
    Save {
        draft: DraftId,
        drawer: DrawerId,
        doc: Option<DocId>,
        key: DatumKey,
        value: Value,
        base: DatumVersion,
    },
    /// The place `from` is `to` from now on, for whoever comes back to it.
    Settle {
        from: Destination,
        to: Destination,
    },
    IssueInvite {
        generation: u64,
        drawer: DrawerId,
        grant_role: KnownInviteGrantRole,
        title: Option<String>,
        summary: Option<String>,
    },
    CopyText(String),
    ManageInvite {
        drawer: DrawerId,
        action: InviteAction,
    },
    RemoveMember {
        drawer: DrawerId,
        who: PrincipalKey,
        standing: MemberStanding,
    },
    DismissDrawer(DrawerId),
    OpenInvite {
        generation: u64,
        link: String,
    },
    LoadProfile,
    SubmitInviteBid {
        link: String,
        bidder: Bidder,
    },
    FetchProfile {
        drawer: DrawerId,
        proxy: PrincipalKey,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct State {
    /// The last generation handed out. One count serves everything that is asked for.
    generation: u64,
    listing: u64,
    join_generation: u64,
    /// Whether a view has said what is open since the browser was last off the screen.
    on_screen: bool,
    pub drawers: Load<Rc<[DrawerView]>>,
    pub opened: Opened,
    pub visit: Option<OpenDrawer>,
    pub page: Option<Page>,
    pub selection: Selection,
    pub layout: Layout,
    pub drafts: BTreeMap<DraftId, Draft>,
    pub creating_drawer: bool,
    pub drawer_problem: Option<BrowseError>,
    pub context_tab: ContextTab,
    pub members: Option<(DrawerId, Load<Rc<[MemberEntry]>>)>,
    pub invites: BTreeMap<DrawerId, InvitesLoad>,
    watched_invites: Vec<DrawerId>,
    pub people: PeopleUi,
    pub join: JoinDraft,
    /// The profile of this node's own person, as it was when an invite was last opened.
    pub own_profile: Option<OwnProfile>,
    pub dismissing: Option<DrawerId>,
    pub dismiss_error: Option<BrowseError>,
}

/// The shell's two arrangements of a drawer's notes, until a stored presentation chooses.
pub const LIST: Layout = Layout::List {
    label: RowText::Identity,
    detail: None,
};
pub const TILES: Layout = Layout::Tiles {
    label: RowText::Identity,
};

impl Default for State {
    fn default() -> Self {
        Self {
            generation: 0,
            listing: 0,
            join_generation: 0,
            on_screen: false,
            drawers: Load::Loading,
            opened: Opened::Nothing,
            visit: None,
            page: None,
            selection: Selection::default(),
            layout: LIST,
            drafts: BTreeMap::new(),
            creating_drawer: false,
            drawer_problem: None,
            context_tab: ContextTab::Details,
            members: None,
            invites: BTreeMap::new(),
            watched_invites: Vec::new(),
            people: PeopleUi::default(),
            join: JoinDraft::default(),
            own_profile: None,
            dismissing: None,
            dismiss_error: None,
        }
    }
}

impl State {
    /// What is kept when the browser stops and starts again: the drafts and the choices of
    /// arrangement. Whatever was being asked of the node was dropped with it, a save among them, so
    /// a draft that was being saved is one that may be saved again.
    pub fn restarted(&self) -> Self {
        let mut drafts = self.drafts.clone();
        for draft in drafts.values_mut() {
            draft.saving = false;
        }
        Self {
            generation: self.generation,
            selection: self.selection,
            layout: self.layout,
            drafts,
            ..Self::default()
        }
    }

    pub fn next(&self, event: Event) -> (Self, Vec<Effect>) {
        let mut next = self.clone();
        let mut effects = Vec::new();
        next.apply(event, &mut effects);
        (next, effects)
    }

    /// The drawer list's entry for `drawer`.
    pub fn drawer(&self, drawer: DrawerId) -> Option<&DrawerView> {
        self.drawers
            .ready()?
            .iter()
            .find(|view| view.drawer == drawer)
    }

    /// Pending join requests for one drawer across all of its open invites.
    pub fn pending_requests_for(&self, drawer: DrawerId) -> Vec<PendingRequest> {
        let mut out = Vec::new();
        if let Some(view) = self.drawer(drawer) {
            self.collect_pending(view, &mut out);
        }
        out
    }

    fn collect_pending(&self, view: &DrawerView, out: &mut Vec<PendingRequest>) {
        let drawer = view.drawer;
        let Some(InvitesLoad::Ready(invites)) = self.invites.get(&drawer) else {
            return;
        };
        if view.permitted.grant.is_empty() {
            return;
        }
        for invite in invites.iter() {
            if invite.status != InviteRecordStatus::Open {
                continue;
            }
            let can_admit = invite
                .grant_role
                .known()
                .is_some_and(|role| view.permitted.grant.contains(&role));
            for bid in &invite.pending_bids {
                out.push(PendingRequest {
                    drawer,
                    invite_drawer: invite.invite_drawer,
                    grant_role: invite.grant_role.clone(),
                    can_admit,
                    bid: bid.clone(),
                });
            }
        }
    }

    /// Pending join requests across every drawer this device can manage.
    pub fn all_pending_requests(&self) -> Vec<PendingRequest> {
        let mut out = Vec::new();
        if let Some(drawers) = self.drawers.ready() {
            for view in drawers.iter() {
                self.collect_pending(view, &mut out);
            }
        }
        out
    }

    pub fn pending_count_for(&self, drawer: DrawerId) -> usize {
        let Some(InvitesLoad::Ready(invites)) = self.invites.get(&drawer) else {
            return 0;
        };
        invites
            .iter()
            .filter(|invite| invite.status == InviteRecordStatus::Open)
            .map(|invite| invite.pending_bids.len())
            .sum()
    }

    pub fn total_pending_requests(&self) -> usize {
        self.watched_invites
            .iter()
            .map(|drawer| self.pending_count_for(*drawer))
            .sum()
    }

    /// Invite observations may lag a change of rights in either direction. Only the drawer
    /// snapshot says what to offer; the node checks again when it acts.
    pub fn can_manage_drawer(&self, drawer: DrawerId) -> bool {
        self.drawer(drawer)
            .is_some_and(|view| !view.permitted.grant.is_empty())
    }

    pub fn can_grant(&self, drawer: DrawerId, role: KnownInviteGrantRole) -> bool {
        self.drawer(drawer)
            .is_some_and(|view| view.permitted.grant.contains(&role))
    }

    pub fn can_remove(&self, drawer: DrawerId, standing: MemberStanding) -> bool {
        use KnownInviteGrantRole as Role;
        let role = match standing {
            MemberStanding::MemberRead => Role::MemberRead,
            MemberStanding::MemberEdit => Role::MemberEdit,
            MemberStanding::Curator => Role::Curator,
            MemberStanding::MemberManager => Role::MemberManager,
            MemberStanding::Relay => Role::Relay,
            MemberStanding::Owner | MemberStanding::None => return false,
        };
        self.drawer(drawer)
            .is_some_and(|view| view.permitted.remove.contains(&role))
    }

    pub fn members_for(&self, drawer: DrawerId) -> Load<Rc<[MemberEntry]>> {
        match &self.members {
            Some((id, load)) if *id == drawer => load.clone(),
            _ => Load::Loading,
        }
    }

    pub fn invites_for(&self, drawer: DrawerId) -> InvitesLoad {
        if !self.can_manage_drawer(drawer) {
            return InvitesLoad::NotManager;
        }
        self.invites
            .get(&drawer)
            .cloned()
            .unwrap_or(InvitesLoad::Loading)
    }

    /// The draft of what is open, if it has one.
    pub fn open_draft(&self) -> Option<(DraftId, &Draft)> {
        let id = match &self.opened {
            Opened::At(Destination::NewNote { draft, .. }) => DraftId::New(*draft),
            Opened::At(Destination::Datum {
                drawer,
                doc,
                key,
                pin: None,
            }) => DraftId::Note(*drawer, doc.clone(), key.clone()),
            _ => return None,
        };
        let draft = self.drafts.get(&id)?;
        Some((id, draft))
    }

    fn apply(&mut self, event: Event, effects: &mut Vec<Effect>) {
        match event {
            Event::Shown(opened) => self.show(opened, effects),
            Event::Left => {
                self.on_screen = false;
                self.page = None;
                self.opened = Opened::Nothing;
                self.drawers = Load::Loading;
                self.members = None;
                self.invites.clear();
                self.watched_invites.clear();
                self.people = PeopleUi::default();
                if self.visit.take().is_some() {
                    effects.push(Effect::Leave);
                }
            }
            Event::ShowContext => {
                self.context_tab = ContextTab::Details;
                effects.push(Effect::ShowContext);
            }
            Event::SelectContextTab(tab) => {
                self.context_tab = tab;
            }
            Event::Refresh => self.refresh(effects),
            Event::DrawersListed { generation, result } => {
                if generation == self.listing {
                    self.drawers = Load::of(result.map(|mut drawers| {
                        // The node's own documents are not a person's to browse. An older node keeps
                        // them in its default drawer, which stays.
                        drawers.retain(|view| view.realm_default || !view.system);
                        // The node lists them by id. The one every reader has comes first, so where
                        // it stands does not depend on what another drawer's id came out as.
                        drawers.sort_by_key(|view| !view.realm_default);
                        drawers.into()
                    }));
                    self.sync_invite_watches(effects);
                }
            }
            Event::Board { generation, board } => self.follow_board(generation, board, effects),
            Event::VisitEnded { generation, error } => self.end_visit(generation, error, effects),
            Event::Read { generation, result } => self.take_read(generation, result, effects),
            Event::Select(selection) => {
                self.selection = selection;
                // The board follows its notes; the listing is only as new as the last time it was
                // asked for.
                if selection == Selection::Documents {
                    self.list_drawers(effects);
                }
            }
            Event::Arrange(layout) => self.layout = layout,
            Event::CreateDrawer => {
                if !self.creating_drawer {
                    self.creating_drawer = true;
                    self.drawer_problem = None;
                    effects.push(Effect::CreateDrawer);
                }
            }
            Event::DrawerCreated(result) => {
                self.creating_drawer = false;
                match result {
                    Ok(drawer) => {
                        self.list_drawers(effects);
                        effects.push(Effect::Show(Destination::Drawer(drawer)));
                    }
                    Err(error) => self.drawer_problem = Some(error),
                }
            }
            Event::Edit => self.edit(),
            // Only the current editor can act on a draft. In particular, Replace uses this
            // page's read as its new base. Save replies still belong to the original draft.
            Event::Typed(id, _) | Event::Save(id) | Event::Replace(id) | Event::Discard(id)
                if !id.is_open(&self.opened) => {}
            Event::Typed(id, text) => {
                if let Some(draft) = self.drafts.get_mut(&id) {
                    draft.text = text;
                }
            }
            Event::Save(id) => self.save(id, effects),
            Event::DocumentMade(id, doc) => {
                if let Some(draft) = self.drafts.get_mut(&id) {
                    draft.doc = Some(doc);
                }
            }
            Event::Saved(id, result) => self.saved(id, result, effects),
            Event::Replace(id) => {
                let found = self.read_note();
                if let (Some(draft), Some((value, version))) = (self.drafts.get_mut(&id), found) {
                    draft.base = version;
                    draft.over = Some(value);
                    self.save(id, effects);
                }
            }
            Event::Discard(id) => {
                self.drafts.remove(&id);
            }
            event @ (Event::MembersUpdated { .. }
            | Event::InvitesUpdated { .. }
            | Event::PeopleBack
            | Event::OpenInviteSheet
            | Event::PeopleOpenBid { .. }
            | Event::PeopleOpenMember(_)
            | Event::FetchProfile { .. }
            | Event::ProfileFetched { .. }
            | Event::SetInviteRole(_)
            | Event::SetInviteTitle(_)
            | Event::SetInviteNote(_)
            | Event::CreateInvite { .. }
            | Event::InviteCreated(..)
            | Event::CopyInviteLink) => self.apply_people(event, effects),
            event @ (Event::ManageInvite { .. }
            | Event::InviteManaged(_)
            | Event::RemoveMember { .. }
            | Event::MemberRemoved(_)
            | Event::DismissDrawer(_)
            | Event::DrawerDismissed(_, _)) => self.apply_access(event, effects),
            event @ (Event::OpenJoinSheet
            | Event::OpenInitialInvite(_)
            | Event::JoinLinkTyped(_)
            | Event::JoinNameTyped(_)
            | Event::JoinAs(_)
            | Event::ProfileLoaded(_)
            | Event::PreviewInvite
            | Event::InviteOpened { .. }
            | Event::SubmitJoinBid
            | Event::JoinBidSubmitted(_)
            | Event::ResetJoin
            | Event::OpenRequestsSheet) => self.apply_join(event, effects),
        }
    }

    fn apply_people(&mut self, event: Event, effects: &mut Vec<Effect>) {
        match event {
            Event::MembersUpdated { drawer, result } => {
                let matches_open = self.opened_drawer().is_some_and(|open| open == drawer)
                    || self
                        .visit
                        .as_ref()
                        .is_some_and(|visit| visit.drawer == drawer);
                if matches_open {
                    self.members = Some((drawer, Load::of(result.map(Rc::from))));
                }
            }
            Event::InvitesUpdated { drawer, result } => {
                if !self.can_manage_drawer(drawer) {
                    return;
                }
                let load = match result {
                    Ok(invites) => InvitesLoad::Ready(invites.into()),
                    Err(BrowseError::Denied) => InvitesLoad::NotManager,
                    Err(error) => InvitesLoad::Failed(error),
                };
                self.invites.insert(drawer, load);
            }
            Event::PeopleBack => {
                self.people.view = PeopleView::Overview;
                self.people.error = None;
            }
            Event::OpenInviteSheet => {
                if !self
                    .opened_drawer()
                    .is_some_and(|drawer| self.can_manage_drawer(drawer))
                {
                    return;
                }
                self.people.error = None;
                self.people.created_invite = None;
                self.people.copied_invite = false;
                effects.push(Effect::ShowInvite);
            }
            Event::PeopleOpenBid {
                invite_drawer,
                invite_realm,
            } => {
                self.people.view = PeopleView::BidDetail {
                    invite_drawer,
                    invite_realm,
                };
                self.people.error = None;
                // Fetching dials the nodes the bidder named, so it waits for somebody to look.
                let unread = self.all_pending_requests().into_iter().find(|request| {
                    request.invite_drawer == invite_drawer
                        && request.bid.invite_realm == invite_realm
                        && request.bid.verification == VerificationStatus::Unavailable
                });
                if let Some(request) = unread {
                    self.fetch_profile(request.drawer, request.bid.offered_group, effects);
                }
            }
            Event::PeopleOpenMember(proxy) => {
                self.people.view = PeopleView::MemberDetail { proxy };
                self.people.error = None;
                let Some(drawer) = self.opened_drawer() else {
                    return;
                };
                // Only a manager can fetch a member's profile.
                let unread = self.members_for(drawer).ready().is_some_and(|members| {
                    members.iter().any(|member| {
                        member.proxy == proxy
                            && member.verification == VerificationStatus::Unavailable
                    })
                });
                if unread {
                    self.fetch_profile(drawer, proxy, effects);
                }
            }
            Event::FetchProfile { drawer, proxy } => {
                self.people.error = None;
                self.fetch_profile(drawer, proxy, effects);
            }
            Event::ProfileFetched { proxy, result } => {
                self.people.fetching.remove(&proxy);
                if let Err(error) = result {
                    self.people.error = Some(error);
                }
            }
            Event::SetInviteRole(role) => {
                if self
                    .opened_drawer()
                    .is_some_and(|drawer| self.can_grant(drawer, role))
                {
                    self.people.grant_role = role;
                }
            }
            Event::SetInviteTitle(title) => self.people.invite_title = title,
            Event::SetInviteNote(note) => self.people.invite_note = note,
            Event::CreateInvite { drawer } => {
                if self.people.creating_invite.is_none()
                    && self.opened_drawer() == Some(drawer)
                    && self.can_grant(drawer, self.people.grant_role)
                {
                    let generation = self.generation();
                    self.people.creating_invite = Some(generation);
                    self.people.error = None;
                    self.people.copied_invite = false;
                    effects.push(Effect::IssueInvite {
                        generation,
                        drawer,
                        grant_role: self.people.grant_role,
                        title: non_empty(&self.people.invite_title),
                        summary: non_empty(&self.people.invite_note),
                    });
                }
            }
            Event::InviteCreated(generation, result) => {
                if self.people.creating_invite != Some(generation) {
                    return;
                }
                self.people.creating_invite = None;
                match result {
                    Ok(issued) => {
                        self.people.created_invite = Some(issued);
                        self.people.invite_title.clear();
                        self.people.invite_note.clear();
                        self.people.copied_invite = false;
                    }
                    Err(error) => self.people.error = Some(error),
                }
            }
            Event::CopyInviteLink => {
                if !self
                    .opened_drawer()
                    .is_some_and(|drawer| self.can_manage_drawer(drawer))
                {
                    return;
                }
                if let Some(issued) = &self.people.created_invite {
                    let text = issued
                        .invite_url
                        .clone()
                        .unwrap_or_else(|| issued.invite_link.clone());
                    self.people.copied_invite = true;
                    effects.push(Effect::CopyText(text));
                }
            }
            _ => unreachable!("non-people event routed to apply_people"),
        }
    }

    /// Decisions on who gets in or stays, and leaving a drawer oneself.
    fn apply_access(&mut self, event: Event, effects: &mut Vec<Effect>) {
        match event {
            Event::ManageInvite { drawer, action } => {
                if self.people.busy || !self.can_manage_drawer(drawer) {
                    return;
                }
                // Closing and declining grant no role. Admitting without an override grants
                // the invite's role, which the current manager may no longer be able to give.
                if let InviteAction::AdmitBid {
                    invite_drawer,
                    invite_realm,
                    grant_role,
                } = &action
                {
                    let Some(InvitesLoad::Ready(invites)) = self.invites.get(&drawer) else {
                        return;
                    };
                    let Some(invite) = invites.iter().find(|invite| {
                        invite.invite_drawer == *invite_drawer
                            && invite.status == InviteRecordStatus::Open
                            && invite
                                .pending_bids
                                .iter()
                                .any(|bid| bid.invite_realm == *invite_realm)
                    }) else {
                        return;
                    };
                    let role = grant_role.or_else(|| invite.grant_role.known());
                    if !role.is_some_and(|role| self.can_grant(drawer, role)) {
                        return;
                    }
                }
                self.people.busy = true;
                self.people.error = None;
                effects.push(Effect::ManageInvite { drawer, action });
            }
            Event::InviteManaged(result) => {
                self.people.busy = false;
                match result {
                    Ok(()) => {
                        if matches!(self.people.view, PeopleView::BidDetail { .. }) {
                            self.people.view = PeopleView::Overview;
                        }
                    }
                    Err(error) => self.people.error = Some(error),
                }
            }
            Event::RemoveMember {
                drawer,
                who,
                standing,
            } => {
                if !self.people.busy && self.can_remove(drawer, standing) {
                    self.people.busy = true;
                    self.people.error = None;
                    effects.push(Effect::RemoveMember {
                        drawer,
                        who,
                        standing,
                    });
                }
            }
            Event::MemberRemoved(result) => {
                self.people.busy = false;
                match result {
                    Ok(()) => {
                        if matches!(self.people.view, PeopleView::MemberDetail { .. }) {
                            self.people.view = PeopleView::Overview;
                        }
                    }
                    Err(error) => self.people.error = Some(error),
                }
            }
            Event::DismissDrawer(drawer) => {
                if self.dismissing.is_none() {
                    self.dismissing = Some(drawer);
                    self.dismiss_error = None;
                    effects.push(Effect::DismissDrawer(drawer));
                }
            }
            Event::DrawerDismissed(drawer, result) => {
                if self.dismissing == Some(drawer) {
                    self.dismissing = None;
                }
                match result {
                    Ok(()) => {
                        self.dismiss_error = None;
                        self.invites.remove(&drawer);
                        if self.opened_drawer().is_some_and(|open| open == drawer) {
                            effects.push(Effect::ShowList);
                        }
                    }
                    Err(error) => self.dismiss_error = Some(error),
                }
            }
            _ => unreachable!("non-access event routed to apply_access"),
        }
    }

    /// The name the join sheet shows in place of asking for one.
    pub fn profile_name(&self) -> Option<&str> {
        self.own_profile.as_ref()?.display_name.as_deref()
    }

    fn bidder(&self) -> Bidder {
        let name = non_empty(&self.join.display_name);
        match self.join.join_as {
            JoinAs::Stated => Bidder::Stated { name },
            JoinAs::Profile if self.profile_name().is_some() => Bidder::Profile { name: None },
            // Nobody who leaves the name out wants a profile made for them.
            JoinAs::Profile if name.is_none() && self.own_profile.is_none() => {
                Bidder::Stated { name }
            }
            JoinAs::Profile => Bidder::Profile { name },
        }
    }

    fn fetch_profile(&mut self, drawer: DrawerId, proxy: PrincipalKey, effects: &mut Vec<Effect>) {
        if self.can_manage_drawer(drawer) && self.people.fetching.insert(proxy) {
            effects.push(Effect::FetchProfile { drawer, proxy });
        }
    }

    fn apply_join(&mut self, event: Event, effects: &mut Vec<Effect>) {
        match event {
            Event::OpenJoinSheet => {
                self.join.error = None;
                effects.push(Effect::ShowJoin);
            }
            Event::OpenInitialInvite(link) => {
                let generation = self.generation();
                self.join_generation = generation;
                self.join = JoinDraft {
                    link: link.clone(),
                    opening: true,
                    ..JoinDraft::default()
                };
                effects.push(Effect::ShowJoin);
                effects.push(Effect::LoadProfile);
                effects.push(Effect::OpenInvite { generation, link });
            }
            Event::JoinLinkTyped(link) => {
                self.join.link = link;
                self.join.preview = None;
                self.join.submitted = None;
                self.join.error = None;
            }
            Event::JoinNameTyped(name) => self.join.display_name = name,
            Event::JoinAs(join_as) => self.join.join_as = join_as,
            Event::ProfileLoaded(result) => match result {
                Ok(profile) => self.own_profile = profile,
                Err(error) => self.join.error = Some(error),
            },
            Event::PreviewInvite => {
                let link = self.join.link.trim().to_owned();
                if !link.is_empty() && !self.join.opening {
                    let generation = self.generation();
                    self.join_generation = generation;
                    self.join.opening = true;
                    self.join.preview = None;
                    self.join.submitted = None;
                    self.join.error = None;
                    effects.push(Effect::LoadProfile);
                    effects.push(Effect::OpenInvite { generation, link });
                }
            }
            Event::InviteOpened { generation, result } => {
                if generation == self.join_generation {
                    self.join.opening = false;
                    self.join.preview = Some(result);
                }
            }
            Event::SubmitJoinBid => {
                let link = self.join.link.trim().to_owned();
                if !link.is_empty() && !self.join.submitting && self.join.submitted.is_none() {
                    self.join.submitting = true;
                    self.join.error = None;
                    let bidder = self.bidder();
                    effects.push(Effect::SubmitInviteBid { link, bidder });
                }
            }
            Event::JoinBidSubmitted(result) => {
                self.join.submitting = false;
                match result {
                    Ok(submitted) => {
                        self.join.submitted = Some(submitted);
                        // Clear the raw invite bearer secret once the bid is sent.
                        self.join.link.clear();
                    }
                    Err(error) => self.join.error = Some(error),
                }
            }
            Event::ResetJoin => {
                self.join_generation = self.generation();
                self.join = JoinDraft::default();
            }
            Event::OpenRequestsSheet => {
                effects.push(Effect::ShowRequests);
            }
            _ => unreachable!("non-join event routed to apply_join"),
        }
    }

    fn opened_drawer(&self) -> Option<DrawerId> {
        match &self.opened {
            Opened::At(at) => Some(at.drawer()),
            Opened::Nothing | Opened::Unknown => None,
        }
    }

    fn sync_invite_watches(&mut self, effects: &mut Vec<Effect>) {
        let mut next: Vec<DrawerId> = self
            .drawers
            .ready()
            .into_iter()
            .flat_map(|drawers| drawers.iter())
            .filter(|view| !view.permitted.grant.is_empty())
            .map(|view| view.drawer)
            .collect();
        next.sort();
        next.dedup();
        if next != self.watched_invites {
            // Drop manager-only data before rendering the changed drawer, even while a
            // previous invite feed still has an update in flight.
            self.invites.retain(|id, _| next.binary_search(id).is_ok());
            if self
                .opened_drawer()
                .is_some_and(|drawer| next.binary_search(&drawer).is_err())
            {
                self.people.created_invite = None;
                self.people.creating_invite = None;
                self.people.copied_invite = false;
            }
            self.watched_invites = next.clone();
            effects.push(Effect::WatchInvites(next));
        }
    }

    fn generation(&mut self) -> u64 {
        self.generation += 1;
        self.generation
    }

    fn list_drawers(&mut self, effects: &mut Vec<Effect>) {
        self.listing = self.generation();
        effects.push(Effect::ListDrawers {
            generation: self.listing,
        });
    }

    fn show(&mut self, opened: Opened, effects: &mut Vec<Effect>) {
        // Every view says what is open, so only the first to say it does anything.
        if self.on_screen && self.opened == opened {
            return;
        }
        self.on_screen = true;
        self.opened = opened;
        let Opened::At(at) = self.opened.clone() else {
            self.page = None;
            self.members = None;
            self.people.drawer = None;
            self.people.creating_invite = None;
            self.people.view = PeopleView::Overview;
            self.people.created_invite = None;
            self.people.copied_invite = false;
            self.people.error = None;
            if self.visit.take().is_some() {
                effects.push(Effect::Leave);
            }
            self.list_drawers(effects);
            return;
        };
        if self.people.drawer != Some(at.drawer()) {
            let grant_role = self.people.grant_role;
            self.people = PeopleUi {
                drawer: Some(at.drawer()),
                grant_role,
                ..PeopleUi::default()
            };
            self.members = Some((at.drawer(), Load::Loading));
        }
        // A place in the drawer that is open goes on using it, so stepping between a drawer and its
        // notes does not start the drawer again.
        let stays = self.visit.as_ref().is_some_and(|visit| {
            visit.drawer == at.drawer() && !matches!(visit.board, Load::Failed(_))
        });
        if !stays {
            self.retry_invites(effects);
            self.visit(at.drawer(), effects);
        }
        self.page = None;
        // The list the drawer was picked from is as new as this step. The documents it lists are
        // shown only on this page, and may have changed while another was open.
        let lists_documents =
            matches!(at, Destination::Drawer(_)) && self.selection == Selection::Documents;
        if lists_documents || self.drawers.ready().is_none() {
            self.list_drawers(effects);
        }
        match &at {
            Destination::Drawer(_) => {}
            Destination::Document { .. } | Destination::Datum { .. } => self.read(at, effects),
            Destination::NewNote { drawer, draft } => {
                self.drafts
                    .entry(DraftId::New(*draft))
                    .or_insert_with(|| Draft {
                        drawer: *drawer,
                        text: String::new(),
                        doc: None,
                        key: main_note(),
                        base: DatumVersion::default(),
                        over: None,
                        saving: false,
                        problem: None,
                    });
            }
        }
    }

    fn visit(&mut self, drawer: DrawerId, effects: &mut Vec<Effect>) {
        let generation = self.generation();
        self.visit = Some(OpenDrawer {
            generation,
            drawer,
            board: Load::Loading,
        });
        effects.push(Effect::Visit { generation, drawer });
    }

    fn read(&mut self, at: Destination, effects: &mut Vec<Effect>) {
        let generation = self.generation();
        // Reading the same place again keeps what is shown until the answer replaces it.
        let content = match self.page.take() {
            Some(Page {
                at: shown,
                content: content @ Load::Ready(_),
                ..
            }) if shown == at => content,
            _ => Load::Loading,
        };
        self.page = Some(Page {
            generation,
            at: at.clone(),
            content,
            reading: true,
            overtaken: false,
        });
        effects.push(Effect::Read { generation, at });
    }

    fn reread(&mut self, effects: &mut Vec<Effect>) {
        if let Some(at) = self.page.as_ref().map(|page| page.at.clone()) {
            self.read(at, effects);
        }
    }

    /// Retry only on an explicit refresh or a new visit, never on every draw or feed event.
    /// Reconciliation leaves healthy watches alone. Missing rows render as loading.
    fn retry_invites(&mut self, effects: &mut Vec<Effect>) {
        let before = self.invites.len();
        self.invites
            .retain(|_, load| !matches!(load, InvitesLoad::Failed(_) | InvitesLoad::NotManager));
        if self.invites.len() != before {
            effects.push(Effect::WatchInvites(self.watched_invites.clone()));
        }
    }

    fn refresh(&mut self, effects: &mut Vec<Effect>) {
        self.retry_invites(effects);
        self.list_drawers(effects);
        let failed = self
            .visit
            .as_ref()
            .filter(|visit| matches!(visit.board, Load::Failed(_)))
            .map(|visit| visit.drawer);
        if let Some(drawer) = failed {
            self.visit(drawer, effects);
        }
        self.reread(effects);
    }

    fn follow_board(&mut self, generation: u64, board: Board, effects: &mut Vec<Effect>) {
        let Some(visit) = self
            .visit
            .as_mut()
            .filter(|visit| visit.generation == generation)
        else {
            return;
        };
        let rows = Rc::clone(&board.rows);
        visit.board = Load::Ready(board);
        let Some(page) = self.page.as_mut() else {
            return;
        };
        if page.reading {
            page.overtaken = true;
        } else if page.behind(&rows) {
            self.reread(effects);
        }
    }

    fn end_visit(&mut self, generation: u64, error: BrowseError, effects: &mut Vec<Effect>) {
        let Some(visit) = self
            .visit
            .as_mut()
            .filter(|visit| visit.generation == generation)
        else {
            return;
        };
        // What was read through a drawer goes with the reach into it. A draft is the reader's own
        // and stays.
        if matches!(
            error,
            BrowseError::Denied | BrowseError::Lapsed | BrowseError::UnknownDrawer
        ) {
            if let Some(page) = &mut self.page {
                page.content = Load::Failed(error.clone());
                self.generation += 1;
                page.generation = self.generation;
                page.reading = false;
            }
        }
        visit.board = Load::Failed(error);
        self.list_drawers(effects);
    }

    fn take_read(
        &mut self,
        generation: u64,
        result: Result<Rc<DocumentRead>, BrowseError>,
        effects: &mut Vec<Effect>,
    ) {
        let rows = self
            .visit
            .as_ref()
            .and_then(|visit| visit.board.ready())
            .map(|board| Rc::clone(&board.rows));
        let Some(page) = self
            .page
            .as_mut()
            .filter(|page| page.generation == generation)
        else {
            return;
        };
        page.content = Load::of(result);
        page.reading = false;
        let overtaken = std::mem::take(&mut page.overtaken);
        // Only a board that moved during the read asks for another, so an index that disagrees with
        // the document cannot keep this going.
        if overtaken && rows.is_some_and(|rows| page.behind(&rows)) {
            self.reread(effects);
        }
    }

    /// The note that is open as it was last read, and its version.
    fn read_note(&self) -> Option<(Value, DatumVersion)> {
        let page = self.page.as_ref()?;
        if !matches!(page.at, Destination::Datum { pin: None, .. }) {
            return None;
        }
        match page.content.ready()?.value.as_ref()? {
            DatumRead::Accepted { value, version, .. } if note_text(value).is_some() => {
                Some((value.clone(), version.clone()))
            }
            _ => None,
        }
    }

    fn edit(&mut self) {
        let Some((value, base)) = self.read_note() else {
            return;
        };
        let Some(Page {
            at: Destination::Datum {
                drawer, doc, key, ..
            },
            ..
        }) = &self.page
        else {
            return;
        };
        self.drafts
            .entry(DraftId::Note(*drawer, doc.clone(), key.clone()))
            .or_insert_with(|| Draft {
                drawer: *drawer,
                text: note_text(&value).expect("only a note is edited"),
                doc: Some(doc.clone()),
                key: key.clone(),
                base,
                over: Some(value),
                saving: false,
                problem: None,
            });
    }

    fn save(&mut self, id: DraftId, effects: &mut Vec<Effect>) {
        let Some(draft) = self.drafts.get_mut(&id).filter(|draft| !draft.saving) else {
            return;
        };
        draft.saving = true;
        draft.problem = None;
        effects.push(Effect::Save {
            draft: id,
            drawer: draft.drawer,
            doc: draft.doc.clone(),
            key: draft.key.clone(),
            value: note_value(&draft.text, draft.over.as_ref()),
            base: draft.base.clone(),
        });
    }

    fn saved(&mut self, id: DraftId, result: Result<(), BrowseError>, effects: &mut Vec<Effect>) {
        let Some(mut draft) = self.drafts.remove(&id) else {
            return;
        };
        draft.saving = false;
        // A new note that was written, or that someone else wrote first, is a note like any other
        // from here on: its page becomes the note's.
        let settles = match (&id, &draft.doc) {
            (DraftId::New(number), Some(doc))
                if matches!(result, Ok(()) | Err(BrowseError::Conflict)) =>
            {
                Some((
                    Destination::NewNote {
                        drawer: draft.drawer,
                        draft: *number,
                    },
                    Destination::Datum {
                        drawer: draft.drawer,
                        doc: doc.clone(),
                        key: draft.key.clone(),
                        pin: None,
                    },
                    DraftId::Note(draft.drawer, doc.clone(), draft.key.clone()),
                ))
            }
            _ => None,
        };
        let conflict = result == Err(BrowseError::Conflict);
        let id = settles
            .as_ref()
            .map_or(id, |(_, _, settled)| settled.clone());
        if let Err(error) = result {
            draft.problem = Some(error);
            self.drafts.insert(id.clone(), draft);
        }
        if let Some((from, to, _)) = settles {
            effects.push(Effect::Settle {
                from: from.clone(),
                to: to.clone(),
            });
            if self.opened == Opened::At(from) {
                self.show(Opened::At(to), effects);
            }
            return;
        }
        if id.is_open(&self.opened) && (conflict || !self.drafts.contains_key(&id)) {
            self.reread(effects);
        }
    }
}

impl Page {
    /// Whether the drawer's board names a version of what is shown that is newer than what was
    /// read. A page at pinned heads shows those heads and is never behind.
    fn behind(&self, rows: &[NoteRow]) -> bool {
        let doc = match &self.at {
            Destination::Document { doc, .. } | Destination::Datum { doc, pin: None, .. } => doc,
            _ => return false,
        };
        let mut rows = rows.iter().filter(|row| row.doc == *doc);
        match &self.content {
            Load::Ready(read) => rows.any(|row| {
                read.datums
                    .get(&row.key)
                    .is_none_or(|version| version.clock < row.version.clock)
            }),
            Load::Failed(BrowseError::NotHere) => rows.next().is_some(),
            Load::Loading | Load::Failed(_) => false,
        }
    }

    /// The heads this page was read at.
    pub fn heads(&self) -> Option<&[ChangeHash]> {
        self.content.ready().map(|read| read.heads.as_slice())
    }
}

fn non_empty(value: &str) -> Option<String> {
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}
