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

use crate::browser::BrowseError;
use crate::browser::Coverage;
use crate::browser::document::DocumentRead;
use crate::browser::document::main_note;
use crate::browser::document::note_text;
use crate::browser::document::note_value;
use crate::browser::route::Destination;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::doc::ChangeHash;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::DrawerView;
use daytxt_views::presentation::Layout;
use daytxt_views::presentation::RowText;
use serde_json::Value;
use std::collections::BTreeMap;
use std::rc::Rc;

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

/// One note a drawer selects. It names the note and its version; its text is read when it is
/// opened.
#[derive(Clone, Debug, PartialEq)]
pub struct NoteRow {
    pub doc: DocId,
    pub key: DatumKey,
    pub version: DatumVersion,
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
    pub drawer: DrawerRef,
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
}

/// Which note a draft is of.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum DraftId {
    /// The new note [`Destination::NewNote`] names.
    New(u64),
    Note(DocId, DatumKey),
}

/// Text that is not saved. It is kept until it is saved or discarded, wherever the reader goes.
#[derive(Clone, Debug, PartialEq)]
pub struct Draft {
    pub drawer: DrawerRef,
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

#[derive(Clone, Debug)]
pub enum Event {
    Shown(Opened),
    /// Nothing of the browser is on screen any more.
    Left,
    Refresh,
    /// Show the context of the page that is open.
    ShowContext,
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
    DrawerCreated(Result<DrawerRef, BrowseError>),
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
}

/// Something to do outside the state.
#[derive(Clone, Debug, PartialEq)]
pub enum Effect {
    ListDrawers {
        generation: u64,
    },
    /// Open `drawer` and follow its notes, ending the visit before it.
    Visit {
        generation: u64,
        drawer: DrawerRef,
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
    /// Ask the shell to open the context sheet.
    ShowContext,
    Save {
        draft: DraftId,
        drawer: DrawerRef,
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
}

#[derive(Clone, Debug, PartialEq)]
pub struct State {
    /// The last generation handed out. One count serves everything that is asked for.
    generation: u64,
    listing: u64,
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
}

/// The shell's two arrangements of a drawer's notes, until a stored presentation chooses.
pub const LIST: Layout = Layout::List {
    label: RowText::Identity,
    detail: Some(RowText::Key),
};
pub const TILES: Layout = Layout::Tiles {
    label: RowText::Identity,
};

impl Default for State {
    fn default() -> Self {
        Self {
            generation: 0,
            listing: 0,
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
    pub fn drawer(&self, drawer: &DrawerRef) -> Option<&DrawerView> {
        self.drawers
            .ready()?
            .iter()
            .find(|view| view.drawer == *drawer)
    }

    /// The draft of what is open, if it has one.
    pub fn open_draft(&self) -> Option<(DraftId, &Draft)> {
        let id = match &self.opened {
            Opened::At(Destination::NewNote { draft, .. }) => DraftId::New(*draft),
            Opened::At(Destination::Datum {
                doc,
                key,
                pin: None,
                ..
            }) => DraftId::Note(doc.clone(), key.clone()),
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
                if self.visit.take().is_some() {
                    effects.push(Effect::Leave);
                }
            }
            Event::ShowContext => effects.push(Effect::ShowContext),
            Event::Refresh => self.refresh(effects),
            Event::DrawersListed { generation, result } => {
                if generation == self.listing {
                    self.drawers = Load::of(result.map(|mut drawers| {
                        // The node lists them by id. The one every reader has comes first, so where
                        // it stands does not depend on what another drawer's id came out as.
                        drawers.sort_by_key(|view| !view.realm_default);
                        drawers.into()
                    }));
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
            if self.visit.take().is_some() {
                effects.push(Effect::Leave);
            }
            self.list_drawers(effects);
            return;
        };
        // A place in the drawer that is open goes on using it, so stepping between a drawer and its
        // notes does not start the drawer again.
        let stays = self.visit.as_ref().is_some_and(|visit| {
            visit.drawer == *at.drawer() && !matches!(visit.board, Load::Failed(_))
        });
        if !stays {
            self.visit(at.drawer().clone(), effects);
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
                        drawer: drawer.clone(),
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

    fn visit(&mut self, drawer: DrawerRef, effects: &mut Vec<Effect>) {
        let generation = self.generation();
        self.visit = Some(OpenDrawer {
            generation,
            drawer: drawer.clone(),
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

    fn refresh(&mut self, effects: &mut Vec<Effect>) {
        self.list_drawers(effects);
        let failed = self
            .visit
            .as_ref()
            .filter(|visit| matches!(visit.board, Load::Failed(_)))
            .map(|visit| visit.drawer.clone());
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
            .entry(DraftId::Note(doc.clone(), key.clone()))
            .or_insert_with(|| Draft {
                drawer: drawer.clone(),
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
            drawer: draft.drawer.clone(),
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
                        drawer: draft.drawer.clone(),
                        draft: *number,
                    },
                    Destination::Datum {
                        drawer: draft.drawer.clone(),
                        doc: doc.clone(),
                        key: draft.key.clone(),
                        pin: None,
                    },
                    DraftId::Note(doc.clone(), draft.key.clone()),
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
        let open = match (&self.page, &id) {
            (
                Some(Page {
                    at: Destination::Datum { doc, key, .. },
                    ..
                }),
                DraftId::Note(saved, slot),
            ) => doc == saved && key == slot,
            _ => false,
        };
        if open && (conflict || !self.drafts.contains_key(&id)) {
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
