//! What the shell's navigation stack names for the browser.
//!
//! The stack belongs to the shell (ADR 032 §3) and holds plain text, which any micro may ask to
//! open and may read back while it is shown. So the browser hands the shell a *token*: random, made
//! here, and meaning nothing outside this process. A drawer or document named by someone else has
//! no token, and a token nobody was given resolves to nothing.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::doc::ChangeHash;
use big_cabinet_core::drawer::node::DrawerRef;

/// A place in the browser. The list of drawers is the panel itself and has no destination.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Destination {
    Drawer(DrawerRef),
    /// A document and the datums it holds, reached through `drawer`.
    Document {
        drawer: DrawerRef,
        doc: DocId,
    },
    /// One datum's value: as it is now, or as it was at `pin`.
    Datum {
        drawer: DrawerRef,
        doc: DocId,
        key: DatumKey,
        pin: Option<Vec<ChangeHash>>,
    },
    /// A note being written for `drawer` that has no document yet.
    NewNote {
        drawer: DrawerRef,
        draft: u64,
    },
}

impl Destination {
    /// The drawer the place is reached through: what it may read is what this drawer gives.
    pub fn drawer(&self) -> &DrawerRef {
        match self {
            Self::Drawer(drawer)
            | Self::Document { drawer, .. }
            | Self::Datum { drawer, .. }
            | Self::NewNote { drawer, .. } => drawer,
        }
    }
}

/// The tokens handed out, for as long as the browser is installed: the shell's stack outlives an
/// activation of the micro, so the places it names have to as well.
#[derive(Default)]
pub struct Routes {
    places: RefCell<HashMap<String, Destination>>,
    tokens: RefCell<HashMap<Destination, String>>,
    drafts: Cell<u64>,
}

impl Routes {
    /// The token of `destination`. The same place has the same token, which is what lets a row know
    /// that it is the open one.
    pub fn token(&self, destination: &Destination) -> String {
        if let Some(token) = self.tokens.borrow().get(destination) {
            return token.clone();
        }
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).expect("the host has a source of randomness");
        let token = format!("{:032x}", u128::from_be_bytes(bytes));
        self.name(token.clone(), destination.clone());
        token
    }

    /// The place `token` names, or `None` for a token that was never handed out.
    pub fn resolve(&self, token: &str) -> Option<Destination> {
        self.places.borrow().get(token).cloned()
    }

    /// A place to write a new note for `drawer`.
    pub fn new_note(&self, drawer: &DrawerRef) -> String {
        let draft = self.drafts.get();
        self.drafts.set(draft + 1);
        self.token(&Destination::NewNote {
            drawer: drawer.clone(),
            draft,
        })
    }

    /// Makes the token of `from` name `to`: the page a note was written on becomes the note's own,
    /// so back and forward find the note where the empty page was.
    pub fn settle(&self, from: &Destination, to: Destination) {
        let token = self
            .tokens
            .borrow_mut()
            .remove(from)
            .expect("only a place that was opened settles");
        self.name(token, to);
    }

    fn name(&self, token: String, destination: Destination) {
        self.tokens
            .borrow_mut()
            .insert(destination.clone(), token.clone());
        self.places.borrow_mut().insert(token, destination);
    }
}
