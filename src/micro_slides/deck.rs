//! The deck: where it lives (one Lab note document, found among the node's drawers), how it is
//! read and saved, and the state of the stage and the editor.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::doc;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service;
#[cfg(target_os = "wasi")]
use clay_mdk::Context;
use clay_mdk::method_core::Method;
use clay_mdk::method_core::Unary;
use clay_mdk::method_core::XrpcMethod;
use dioxus::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use super::markup::Deck;

/// The deck shown until one is found or saved: the demo's own deck.
pub(super) const DEFAULT_DECK: &str = include_str!("default-deck.html");

/// Where a deck lives once found or saved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Home {
    pub drawer: DrawerRef,
    pub doc: DocId,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub(super) struct State {
    /// The deck as last parsed from `source`.
    pub deck: Deck,
    /// The deck's HTML, what the editor shows and what is saved.
    pub source: String,
    pub home: Option<Home>,
    pub slide: usize,
    /// Whether the editor is open; the stage is hidden while it is.
    pub editing: bool,
    /// What the editor's field holds while it is open.
    pub draft: Option<String>,
    pub busy: bool,
    pub notice: Option<String>,
}

impl State {
    pub(super) fn bundled() -> Self {
        Self {
            deck: super::markup::parse(DEFAULT_DECK),
            source: DEFAULT_DECK.to_owned(),
            ..Default::default()
        }
    }

    /// The slide the stage shows.
    pub(super) fn slide(&self) -> &[super::markup::Node] {
        self.deck
            .slides
            .get(self.slide)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub(super) fn count(&self) -> usize {
        self.deck.slides.len().max(1)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Event {
    Load,
    /// The node answered the search for a deck.
    Loaded(Result<Option<(Home, String)>, String>),
    Next,
    Prev,
    Edit,
    Change(String),
    Cancel,
    Save,
    Saved(Result<Home, String>),
}

/// A request the state change asks the node for.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Request {
    Load,
    Save { source: String, home: Option<Home> },
}

/// The one place the state is written: `event` moves the state and names the requests it needs.
pub(super) fn reduce(mut state: Signal<State>, event: Event) -> Vec<Request> {
    match event {
        Event::Load => {
            state.write().busy = true;
            vec![Request::Load]
        }
        Event::Loaded(found) => {
            let mut s = state.write();
            s.busy = false;
            match found {
                Ok(Some((home, source))) => {
                    s.home = Some(home);
                    s.source = source;
                    s.deck = super::markup::parse(&s.source);
                    s.slide = 0;
                    s.notice = None;
                }
                Ok(None) => {
                    s.notice = Some("No deck on this node yet: showing the bundled one".into())
                }
                Err(error) if error.contains("MissingAuthority") => {
                    s.notice = Some(
                        "Slides is not granted node access yet: showing the bundled deck".into(),
                    )
                }
                Err(error) => s.notice = Some(format!("Deck not read: {error}")),
            }
            Vec::new()
        }
        Event::Next => {
            let mut s = state.write();
            s.slide = (s.slide + 1).min(s.count() - 1);
            Vec::new()
        }
        Event::Prev => {
            let mut s = state.write();
            s.slide = s.slide.saturating_sub(1);
            Vec::new()
        }
        Event::Edit => {
            let mut s = state.write();
            s.editing = true;
            s.draft = Some(s.source.clone());
            s.notice = None;
            Vec::new()
        }
        Event::Change(text) => {
            state.write().draft = Some(text);
            Vec::new()
        }
        Event::Cancel => {
            let mut s = state.write();
            s.editing = false;
            s.draft = None;
            Vec::new()
        }
        Event::Save => {
            let mut s = state.write();
            let Some(source) = s.draft.take() else {
                return Vec::new();
            };
            s.editing = false;
            s.busy = true;
            s.deck = super::markup::parse(&source);
            s.slide = 0;
            s.source = source.clone();
            vec![Request::Save {
                source,
                home: s.home.clone(),
            }]
        }
        Event::Saved(outcome) => {
            let mut s = state.write();
            s.busy = false;
            s.notice = Some(match outcome {
                Ok(home) => {
                    s.home = Some(home);
                    "Saved".into()
                }
                Err(error) => format!("Not saved: {error}"),
            });
            Vec::new()
        }
    }
}

// The requests the micro sends as a guest: the node's requests without their `capability`,
// which a guest may not name. Answer and fail as the original does.
macro_rules! guest_forms {
    ($(
        $(#[$doc:meta])*
        $name:ident for $original:ty { $($(#[$field_meta:meta])* $field:ident: $ty:ty,)* }
    )*) => { $(
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(rename_all = "camelCase")]
        pub(super) struct $name {
            $($(#[$field_meta])* pub(super) $field: $ty,)*
        }

        impl Method for $name {
            type Output = <$original as Method>::Output;
            type Error = <$original as Method>::Error;
            const XRPC: XrpcMethod = <$original as Method>::XRPC;
        }
    )* };
}

guest_forms! {
    /// Founds a document in `drawer` for a new deck.
    PutDoc for service::PutDoc {
        drawer: DrawerRef,
    }

    WriteDatums for doc::WriteDatums {
        drawer: DrawerId,
        doc_id: DocId,
        mode: WriteMode,
        set: BTreeMap<DatumKey, serde_json::Value>,
    }

    ReadDatums for doc::ReadDatums {
        doc_id: DocId,
        at: At,
        datums: BTreeSet<DatumKey>,
    }
}

/// What a request is sent through. Only a guest has a transport to the node.
#[derive(Clone)]
pub(super) struct Node {
    #[cfg(target_os = "wasi")]
    pub context: Context,
}

/// Asks the node for what `request` names and returns the event that carries the answer.
pub(super) async fn run(node: &Node, request: Request) -> Event {
    match request {
        Request::Load => Event::Loaded(find(node).await),
        Request::Save { source, home } => Event::Saved(save(node, source, home).await),
    }
}

/// The first note document on the node that holds HTML, among the drawers listed.
async fn find(node: &Node) -> Result<Option<(Home, String)>, String> {
    let listed = call(node, service::ListDrawers { capability: None }).await?;
    for view in &listed.drawers {
        for doc in view.docs.iter().take(64) {
            if let Some(text) = read(node, &doc.doc).await?
                && text.contains('<')
            {
                return Ok(Some((
                    Home {
                        drawer: view.drawer.clone(),
                        doc: doc.doc.clone(),
                    },
                    text,
                )));
            }
        }
    }
    Ok(None)
}

async fn save(node: &Node, source: String, home: Option<Home>) -> Result<Home, String> {
    let key: DatumKey = micro_lab_manifest::NOTE_KEY
        .parse()
        .expect("the note key is a datum key");
    let value = serde_json::json!({"$type": micro_lab_manifest::NOTE, "value": source});
    let (drawer, doc) = match home {
        Some(home) => (home.drawer, home.doc),
        None => {
            let listed = call(node, service::ListDrawers { capability: None }).await?;
            let first = listed
                .drawers
                .first()
                .ok_or_else(|| "no drawer to keep a deck in".to_owned())?
                .drawer
                .clone();
            let founded = call(
                node,
                PutDoc {
                    drawer: first.clone(),
                },
            )
            .await?;
            (first, founded.doc)
        }
    };
    call(
        node,
        WriteDatums {
            drawer: drawer.drawer,
            doc_id: doc.clone(),
            mode: WriteMode::AtCurrent,
            set: [(key, value)].into(),
        },
    )
    .await?;
    Ok(Home { drawer, doc })
}

/// The text of the note `doc` carries, or `None` when it carries none.
async fn read(node: &Node, doc: &DocId) -> Result<Option<String>, String> {
    let key: DatumKey = micro_lab_manifest::NOTE_KEY
        .parse()
        .expect("the note key is a datum key");
    let mut read = call(
        node,
        ReadDatums {
            doc_id: doc.clone(),
            at: At::Current,
            datums: [key.clone()].into(),
        },
    )
    .await?;
    Ok(match read.datums.remove(&key) {
        Some(DatumRead::Accepted { value, .. }) => value
            .get("value")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        _ => None,
    })
}

/// Sends one request as this micro, or says why the node refused it.
async fn call<M>(node: &Node, request: M) -> Result<M::Output, String>
where
    M: Unary,
{
    #[cfg(target_os = "wasi")]
    {
        node.context
            .call(request)
            .await
            .map_err(|error| format!("{error:?}"))
    }
    #[cfg(not(target_os = "wasi"))]
    {
        // The in-process MDK has no transport to the node yet.
        drop((node, request));
        Err("no transport to the node on this backend".into())
    }
}
