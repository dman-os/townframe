//! The drawer experiment as one value and one pure transition.
//!
//! Everything the panel shows is a [`State`], and [`State::next`] is the only thing that
//! changes one: a press or an answer from the node goes in as an [`Event`], and what has to be
//! asked of the node comes out as [`Effect`]s. No transition touches a signal, a task or the
//! node, so the whole workflow is tested here without one.
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::DocId;
use big_cabinet_core::doc::DatumEvent;
use big_cabinet_core::doc::DatumPage;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::InviteView;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use clay_dioxus_kit::Status;
use clay_mdk::ClientError;
use clay_mdk::method_core::ContextError;

/// Only these display strings reach the panel. A transport or domain error can carry an
/// untrusted reply body, so neither its Display nor its Debug form is suitable for the view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Notice {
    pub(super) status: Status,
    pub(super) title: &'static str,
    pub(super) message: &'static str,
}

impl Notice {
    const fn new(status: Status, title: &'static str, message: &'static str) -> Self {
        Self {
            status,
            title,
            message,
        }
    }

    /// The Lab declares this access and the operator has not granted it. It is not a denial:
    /// granting it is all that is missing.
    pub(super) const NOT_GRANTED: Self = Self::new(
        Status::Warning,
        "Not granted yet",
        "The operator has not granted Lab this access. Grant it in Settings, under Node access, then refresh.",
    );
    pub(super) const DENIED: Self = Self::new(
        Status::Danger,
        "Access denied",
        "Lab is not allowed to do this here.",
    );
    pub(super) const NO_NODE: Self = Self::new(
        Status::Warning,
        "Drawers unavailable",
        "This host cannot connect Lab to a node.",
    );
    /// This build links the in-process MDK, which has no node transport. No request was sent,
    /// so this is neither an empty answer nor a decision about grants.
    #[cfg_attr(target_os = "wasi", expect(dead_code))]
    pub(super) const NO_TRANSPORT: Self = Self::new(
        Status::Warning,
        "Drawers unavailable",
        "This version of Lab has no node connection.",
    );
    pub(super) const FAILED: Self = Self::new(
        Status::Warning,
        "That did not work",
        "The node could not complete the request. Refresh to try again.",
    );
    pub(super) const BAD_LINK: Self = Self::new(
        Status::Warning,
        "Not an invite link",
        "Paste the whole link the drawer's owner gave you.",
    );
    pub(super) const INVITE_UNREACHABLE: Self = Self::new(
        Status::Warning,
        "Invite not found",
        "The invite could not be read. The inviting device may be offline.",
    );
    pub(super) const INVITE_OVER: Self = Self::new(
        Status::Warning,
        "Invite closed",
        "This invite no longer takes requests to join.",
    );
    pub(super) const ALREADY_DECIDED: Self = Self::new(
        Status::Info,
        "Already decided",
        "This request to join was already answered.",
    );
    pub(super) const CREATED: Self = Self::new(
        Status::Success,
        "Drawer created",
        "The new drawer is on this device. Nobody else can reach it until you invite them.",
    );
    /// A bid is a request, not membership: nothing is joined until the owner admits it.
    pub(super) const ASKED: Self = Self::new(
        Status::Info,
        "Asked to join",
        "The owner has to admit this device. The drawer appears here after they do: refresh to check.",
    );
    pub(super) const ADMITTED: Self = Self::new(
        Status::Success,
        "Admitted",
        "They can read and edit this drawer once their device hears of it.",
    );
    pub(super) const REMOVED: Self = Self::new(
        Status::Success,
        "Removed",
        "They receive nothing written from now on. What already reached their device stays there.",
    );
    pub(super) const DISMISSED: Self = Self::new(
        Status::Success,
        "Removed from this device",
        "This device no longer keeps the drawer.",
    );
    pub(super) const NOTE_ADDED: Self =
        Self::new(Status::Success, "Note added", "The note is on this device.");
    /// The node accepted the write locally. Whether any other member has it is not known here,
    /// so this never says synced.
    pub(super) const SAVED_HERE: Self = Self::new(
        Status::Success,
        "Saved on this device",
        "Other members receive it when their device next reaches this one.",
    );
    pub(super) const RECEIVED: Self = Self::new(
        Status::Info,
        "Changed elsewhere",
        "This note received a change from another device.",
    );
    pub(super) const NOT_HERE_YET: Self = Self::new(
        Status::Info,
        "Not on this device yet",
        "This note is listed in the drawer and its content has not arrived.",
    );
    pub(super) const UNREADABLE: Self = Self::new(
        Status::Warning,
        "Unreadable note",
        "This note's content is not text this Lab can show.",
    );
    pub(super) const NOT_FOLLOWING: Self = Self::new(
        Status::Warning,
        "Not following changes",
        "Lab stopped hearing of changes to this drawer. Refresh to follow it again.",
    );
    pub(super) const LAPSED: Self = Self::new(
        Status::Warning,
        "Access ended",
        "This device was removed from the drawer. What it already has stays until you remove it.",
    );
    pub(super) const HOSTING_UNAVAILABLE: Self = Self::new(
        Status::Warning,
        "The hosting device did not answer",
        "Nothing was sent or made. Try again when it is online.",
    );
    pub(super) const NOT_LISTED: Self = Self::new(
        Status::Warning,
        "Drawer not listed",
        "The node no longer lists this drawer for Lab.",
    );
}

impl From<ClientError<DrawersError>> for Notice {
    fn from(error: ClientError<DrawersError>) -> Self {
        match error {
            ClientError::Transport { .. } => Self::NO_NODE,
            ClientError::Method(DrawersError::Context(ContextError::MissingAuthority {
                ..
            })) => Self::NOT_GRANTED,
            ClientError::Method(DrawersError::Denied) => Self::DENIED,
            ClientError::Method(DrawersError::InvalidInviteLink) => Self::BAD_LINK,
            ClientError::Method(DrawersError::InviteNotFound) => Self::INVITE_UNREACHABLE,
            ClientError::Method(DrawersError::InviteClosed | DrawersError::InviteExpired) => {
                Self::INVITE_OVER
            }
            ClientError::Method(DrawersError::DuplicateInviteBid) => Self::ALREADY_DECIDED,
            ClientError::Method(DrawersError::HostingUnavailable) => Self::HOSTING_UNAVAILABLE,
            ClientError::Method(_) => Self::FAILED,
        }
    }
}

impl From<ClientError<DocsError>> for Notice {
    fn from(error: ClientError<DocsError>) -> Self {
        match error {
            ClientError::Transport { .. } => Self::NO_NODE,
            ClientError::Method(DocsError::Context(ContextError::MissingAuthority { .. })) => {
                Self::NOT_GRANTED
            }
            ClientError::Method(DocsError::Denied) => Self::DENIED,
            ClientError::Method(DocsError::DocNotFound { .. }) => Self::NOT_HERE_YET,
            ClientError::Method(_) => Self::FAILED,
        }
    }
}

/// The text of a note document as its one note datum reads. A document with no note datum is an
/// empty note, which is what a new one is until its first save.
pub(super) fn note_text(read: Option<DatumRead>) -> Result<String, Notice> {
    match read {
        None | Some(DatumRead::Absent { .. }) => Ok(String::new()),
        Some(DatumRead::Accepted { value, .. }) => value
            .get("value")
            .and_then(|text| text.as_str())
            .map(str::to_owned)
            .ok_or(Notice::UNREADABLE),
        // A change the node holds and has not accepted (its author's standing has not reached
        // this device, say) is not this note's content yet.
        Some(DatumRead::Pending { .. }) => Err(Notice::NOT_HERE_YET),
        Some(DatumRead::Rejected { .. } | DatumRead::Undecodable { .. }) => Err(Notice::UNREADABLE),
    }
}

/// The join form: an invite link someone gave, and the name the owner sees on the request.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Join {
    pub(super) link: String,
    pub(super) name: String,
    /// The node opened `link` and it is an invite. Editing the link forgets it.
    pub(super) checked: bool,
    /// How many requests this form has sent. The fields are not bound to the state (a round
    /// trip must not overwrite typing), so a sent form is emptied by mounting new fields.
    pub(super) sent: u64,
}

/// One note of the open drawer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Note {
    /// What the node last read; `None` until the first answer.
    pub(super) read: Option<Result<String, Notice>>,
    /// The text being edited; `None` while the field shows what was read.
    pub(super) draft: Option<String>,
    /// The text a save that is out carries.
    pub(super) saving: Option<String>,
    /// What last happened to the note: saved here, changed elsewhere, or why a save failed.
    pub(super) mark: Option<Notice>,
    /// How many times the field was refilled with text from the node. The field is not bound
    /// to the state (a round trip must not overwrite typing), so text that arrives while
    /// nothing is being edited is shown by mounting a new field.
    pub(super) fills: u64,
}

impl Note {
    /// The text the field shows.
    pub(super) fn text(&self) -> &str {
        match (&self.draft, &self.read) {
            (Some(draft), _) => draft,
            (None, Some(Ok(read))) => read,
            (None, _) => "",
        }
    }

    /// The draft differs from what the node holds, so there is something to save.
    pub(super) fn dirty(&self) -> bool {
        match (&self.draft, &self.read) {
            (Some(draft), Some(Ok(read))) => draft != read,
            (Some(_), _) => true,
            (None, _) => false,
        }
    }
}

/// The drawer whose page is open.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Open {
    pub(super) drawer: DrawerId,
    /// Which opening this is. An answer carries the visit it was asked in, and one from an
    /// earlier visit (the drawer was closed, or closed and opened again) is dropped.
    visit: u64,
    /// The drawer's invites, which only its owner is shown; `None` until the node answers.
    pub(super) invites: Option<Result<Vec<InviteView>, Notice>>,
    /// The link of the invite issued in this visit, for the owner to hand over.
    pub(super) issued: Option<String>,
    /// The drawer's note documents, as the node's datum frontier names them.
    pub(super) notes: BTreeMap<DocId, Note>,
    /// The frontier cursor the next poll continues from.
    cursor: u64,
    /// The frontier's current state was replayed, so `notes` is every note the drawer has
    /// here and not a part of them.
    pub(super) caught_up: bool,
    /// Why the drawer's changes are no longer followed; `None` while a poll is out.
    pub(super) unfollowed: Option<Notice>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct State {
    /// The node's last answer to listing drawers; `None` until the first.
    pub(super) listing: Option<Result<Vec<DrawerView>, Notice>>,
    /// A listing request is out.
    pub(super) listing_out: bool,
    /// Something changed while a listing was out, so its answer may predate the change and the
    /// drawers are listed once more when it lands.
    relist: bool,
    /// An action is out. One runs at a time: a second press while it is out does nothing.
    pub(super) busy: bool,
    /// How the last action ended.
    pub(super) notice: Option<Notice>,
    pub(super) join: Join,
    pub(super) open: Option<Open>,
    visits: u64,
}

#[derive(Debug, Clone)]
pub(super) enum Event {
    /// The panel opened, or Refresh was pressed.
    Refresh,
    Listed(Result<Vec<DrawerView>, Notice>),
    Create,
    JoinLink(String),
    JoinName(String),
    CheckInvite,
    InviteChecked(Result<(), Notice>),
    AskToJoin,
    Dismiss(DrawerId),
    Open(DrawerId),
    Close,
    Invites {
        visit: u64,
        invites: Result<Vec<InviteView>, Notice>,
    },
    Issue,
    Issued {
        visit: u64,
        link: Result<String, Notice>,
    },
    Admit {
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
    },
    Revoke(GroupKey),
    NewNote,
    /// An action ended, with the notice that says how.
    Acted(Result<Notice, Notice>),
    Polled {
        visit: u64,
        page: Result<DatumPage, Notice>,
    },
    NoteRead {
        visit: u64,
        doc: DocId,
        read: Result<String, Notice>,
    },
    Edit {
        doc: DocId,
        text: String,
    },
    Save(DocId),
    Saved {
        visit: u64,
        doc: DocId,
        outcome: Result<(), Notice>,
    },
}

/// One request to the node. Running it yields the [`Event`] that carries its answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Effect {
    List,
    Create,
    CheckInvite(String),
    AskToJoin {
        link: String,
        name: Option<String>,
    },
    Dismiss(DrawerId),
    ListInvites {
        visit: u64,
        drawer: DrawerId,
    },
    Issue {
        visit: u64,
        drawer: DrawerId,
    },
    Admit {
        drawer: DrawerId,
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
    },
    Revoke {
        drawer: DrawerId,
        who: GroupKey,
    },
    NewNote(DrawerId),
    Poll {
        visit: u64,
        drawer: DrawerId,
        after: u64,
        /// Whether the node should hold when the frontier has nothing new. Replay (`!caught_up`)
        /// asks without holding so an empty drawer answers at once instead of holding on
        /// "Loading notes…" for the full long-poll window.
        hold: bool,
    },
    Read {
        visit: u64,
        doc: DocId,
    },
    Write {
        visit: u64,
        drawer: DrawerId,
        doc: DocId,
        text: String,
    },
}

impl State {
    /// The state after `event`, and what to ask the node for.
    pub(super) fn next(&self, event: Event) -> (State, Vec<Effect>) {
        let mut state = self.clone();
        let effects = match event {
            Event::Refresh => state.refresh(),
            Event::Listed(mut listing) => {
                if let Ok(drawers) = &mut listing {
                    // The node's own documents are not a person's to open or share. An older node keeps
                    // them in its default drawer, which stays.
                    drawers.retain(|view| view.realm_default || !view.system);
                }
                state.listing = Some(listing);
                state.listing_out = false;
                if std::mem::take(&mut state.relist) {
                    state.list()
                } else {
                    vec![]
                }
            }
            Event::JoinLink(link) => {
                state.join.checked = false;
                state.join.link = link;
                vec![]
            }
            Event::JoinName(name) => {
                state.join.name = name;
                vec![]
            }
            Event::Open(drawer) => state.enter(drawer),
            Event::Close => {
                state.open = None;
                state.notice = None;
                vec![]
            }
            Event::Create
            | Event::CheckInvite
            | Event::AskToJoin
            | Event::Dismiss(_)
            | Event::Issue
            | Event::Admit { .. }
            | Event::Revoke(_)
            | Event::NewNote => state.act(event),
            Event::InviteChecked(_) | Event::Issued { .. } | Event::Acted(_) => state.acted(event),
            Event::Invites { visit, invites } => {
                if let Some(open) = state.visit(visit) {
                    open.invites = Some(invites);
                }
                vec![]
            }
            Event::Polled { visit, page } => state.polled(visit, page),
            Event::NoteRead { .. } | Event::Edit { .. } | Event::Save(_) | Event::Saved { .. } => {
                state.note(event)
            }
        };
        (state, effects)
    }

    /// How Lab stands in `drawer`, by the last listing.
    pub(super) fn standing(&self, drawer: DrawerId) -> Option<Standing> {
        let Some(Ok(drawers)) = &self.listing else {
            return None;
        };
        drawers
            .iter()
            .find(|view| view.drawer == drawer)
            .map(|view| view.standing)
    }

    /// The open drawer, when `visit` is its current opening.
    fn visit(&mut self, visit: u64) -> Option<&mut Open> {
        self.open.as_mut().filter(|open| open.visit == visit)
    }

    fn list(&mut self) -> Vec<Effect> {
        if self.listing_out {
            self.relist = true;
            return vec![];
        }
        self.listing_out = true;
        vec![Effect::List]
    }

    /// The open drawer's invites, which the node lists only for its owner.
    fn list_invites(&self) -> Option<Effect> {
        let open = self.open.as_ref()?;
        (self.standing(open.drawer) == Some(Standing::Owner)).then_some(Effect::ListInvites {
            visit: open.visit,
            drawer: open.drawer,
        })
    }

    fn refresh(&mut self) -> Vec<Effect> {
        self.notice = None;
        let mut effects = self.list();
        effects.extend(self.list_invites());
        if let Some(open) = &mut self.open
            && open.unfollowed.take().is_some()
        {
            effects.push(Effect::Poll {
                visit: open.visit,
                drawer: open.drawer,
                after: open.cursor,
                hold: open.caught_up,
            });
        }
        effects
    }

    fn enter(&mut self, drawer: DrawerId) -> Vec<Effect> {
        self.visits += 1;
        self.notice = None;
        let poll = Effect::Poll {
            visit: self.visits,
            drawer,
            after: 0,
            hold: false,
        };
        self.open = Some(Open {
            drawer,
            visit: self.visits,
            invites: None,
            issued: None,
            notes: BTreeMap::new(),
            cursor: 0,
            caught_up: false,
            unfollowed: None,
        });
        std::iter::once(poll).chain(self.list_invites()).collect()
    }

    /// Starts the action `event` asks for, unless one is out or the state has nothing to act on.
    fn act(&mut self, event: Event) -> Vec<Effect> {
        if self.busy {
            return vec![];
        }
        let open = self.open.as_ref();
        let link = self.join.link.trim();
        let effect = match event {
            Event::Create => Some(Effect::Create),
            Event::CheckInvite if !link.is_empty() => Some(Effect::CheckInvite(link.to_owned())),
            Event::AskToJoin if self.join.checked => {
                let name = self.join.name.trim();
                Some(Effect::AskToJoin {
                    link: link.to_owned(),
                    name: (!name.is_empty()).then(|| name.to_owned()),
                })
            }
            Event::Dismiss(drawer) => Some(Effect::Dismiss(drawer)),
            Event::Issue => open.map(|open| Effect::Issue {
                visit: open.visit,
                drawer: open.drawer,
            }),
            Event::Admit {
                invite_drawer,
                invite_realm,
            } => open.map(|open| Effect::Admit {
                drawer: open.drawer,
                invite_drawer,
                invite_realm,
            }),
            Event::Revoke(who) => open.map(|open| Effect::Revoke {
                drawer: open.drawer,
                who,
            }),
            Event::NewNote => open.map(|open| Effect::NewNote(open.drawer)),
            _ => None,
        };
        let Some(effect) = effect else {
            return vec![];
        };
        self.busy = true;
        self.notice = None;
        vec![effect]
    }

    /// The action that was out ended. What it changed is asked for again.
    fn acted(&mut self, event: Event) -> Vec<Effect> {
        self.busy = false;
        match event {
            Event::InviteChecked(checked) => {
                self.join.checked = checked.is_ok();
                self.notice = checked.err();
                return vec![];
            }
            Event::Issued { visit, link } => match link {
                Ok(link) => {
                    if let Some(open) = self.visit(visit) {
                        open.issued = Some(link);
                    }
                }
                Err(notice) => self.notice = Some(notice),
            },
            Event::Acted(outcome) => {
                if outcome == Ok(Notice::ASKED) {
                    self.join = Join {
                        sent: self.join.sent + 1,
                        ..Join::default()
                    };
                }
                self.notice = Some(outcome.unwrap_or_else(|notice| notice));
            }
            _ => unreachable!("only an action's answer ends an action"),
        }
        let mut effects = self.list();
        effects.extend(self.list_invites());
        effects
    }

    /// A page of the open drawer's note frontier: a note datum names a document to read (again),
    /// a leave takes a note away, and the next poll continues from the page's cursor.
    fn polled(&mut self, visit: u64, page: Result<DatumPage, Notice>) -> Vec<Effect> {
        let Some(open) = self.visit(visit) else {
            return vec![];
        };
        let page = match page {
            Ok(page) => page,
            Err(notice) => {
                // A missing grant is the operator's to lift and says so. Anything else is
                // reported as what it means here: the notes may now be stale.
                open.unfollowed = Some(if notice == Notice::NOT_GRANTED {
                    notice
                } else {
                    Notice::NOT_FOLLOWING
                });
                return vec![];
            }
        };
        let mut changed = BTreeSet::new();
        for event in page.events {
            match event {
                DatumEvent::Datum { doc_id, .. } => {
                    open.notes.entry(doc_id.clone()).or_default();
                    changed.insert(doc_id);
                }
                DatumEvent::Leave { doc_id, .. } => {
                    open.notes.remove(&doc_id);
                    changed.remove(&doc_id);
                }
            }
        }
        open.cursor = page.through;
        open.caught_up |= page.caught_up;
        let hold = open.caught_up;
        let drawer = open.drawer;
        changed
            .into_iter()
            .map(|doc| Effect::Read { visit, doc })
            .chain([Effect::Poll {
                visit,
                drawer,
                after: page.through,
                hold,
            }])
            .collect()
    }

    fn note(&mut self, event: Event) -> Vec<Effect> {
        let Some(open) = &mut self.open else {
            return vec![];
        };
        let (visit, drawer) = (open.visit, open.drawer);
        match event {
            Event::NoteRead {
                visit: asked,
                doc,
                read,
            } if asked == visit => {
                // A note that left the drawer while its read was out has no entry to fill.
                if let Some(note) = open.notes.get_mut(&doc) {
                    if let (Some(Ok(before)), Ok(now)) = (&note.read, &read)
                        && before != now
                        // The node hears of this device's own save as of any other change.
                        && note.saving.as_ref() != Some(now)
                    {
                        note.mark = Some(Notice::RECEIVED);
                        // An edit in progress keeps its field: saving it replaces what arrived.
                        if note.draft.is_none() {
                            note.fills += 1;
                        }
                    }
                    note.read = Some(read);
                }
            }
            Event::Edit { doc, text } => {
                if let Some(note) = open.notes.get_mut(&doc) {
                    note.draft = Some(text);
                    note.mark = None;
                }
            }
            Event::Save(doc) => {
                if let Some(note) = open.notes.get_mut(&doc)
                    && note.saving.is_none()
                    && note.dirty()
                    && let Some(text) = note.draft.clone()
                {
                    note.saving = Some(text.clone());
                    note.mark = None;
                    return vec![Effect::Write {
                        visit,
                        drawer,
                        doc,
                        text,
                    }];
                }
            }
            Event::Saved {
                visit: asked,
                doc,
                outcome,
            } if asked == visit => {
                if let Some(note) = open.notes.get_mut(&doc)
                    && let Some(text) = note.saving.take()
                {
                    match outcome {
                        Ok(()) => {
                            // Typing went on while the save was out: that draft stays.
                            if note.draft.as_ref() == Some(&text) {
                                note.draft = None;
                            }
                            note.read = Some(Ok(text));
                            note.mark = Some(Notice::SAVED_HERE);
                        }
                        Err(notice) => note.mark = Some(notice),
                    }
                }
            }
            // An answer from an earlier visit.
            _ => {}
        }
        vec![]
    }
}

pub(super) fn standing_label(standing: Standing) -> &'static str {
    match standing {
        Standing::Owner => "Owner",
        Standing::Member {
            level: MemberLevel::Edit,
        } => "Member (Edit)",
        Standing::Member {
            level: MemberLevel::Read,
        } => "Member (Read)",
        Standing::Relay => "Relay",
        Standing::Lapsed => "Lapsed",
    }
}
