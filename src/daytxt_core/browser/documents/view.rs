//! What the Document panel draws: the address it was opened at, and the opener that can show it.
use std::rc::Rc;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::ReferenceDocId;
use clay_dioxus_kit::Alert;
use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::PanelPage;
use clay_dioxus_kit::Status;
use clay_dioxus_kit::use_pane_rack;
use clay_mdk::Capability;
use clay_mdk::PropValue;
use clay_mdk::hooks::PresentationSlot;
use clay_mdk::hooks::use_ref_status;
use clay_mdk::hooks::use_rows;
use daytxt_views::location::Location;
use dioxus::prelude::*;
use micro_shell::locations::Place;
use micro_shell_manifest::OpenedDocument;

use super::micro::Documents;

/// What the mount's address asks for. The address is fixed for the life of a mount ([`Place`]).
enum Page {
    /// A plain page with nothing to open, such as a panel opened by key or through a tool.
    Waiting,
    /// An address whose shape cannot be opened here.
    Refused(&'static str),
    /// A whole current datum in a concrete document.
    Document(DocId, DatumKey),
}

impl Page {
    fn of(address: Option<&str>) -> Self {
        let Some(address) = address else {
            return Self::Waiting;
        };
        match Location::from_fragment(address) {
            Ok(Location::Datum(datum)) => {
                let reference = datum.subject.location().reference();
                let ReferenceDocId::Concrete(doc) = reference.document() else {
                    unreachable!("an address names a concrete document")
                };
                if !reference.heads().is_empty() || datum.subject.location().fragment().is_some() {
                    return Self::Refused(
                        "This address names an older version of a document, or a part of one. \
                         Only a whole document as it is now can be opened here.",
                    );
                }
                if datum.through.is_none() {
                    return Self::Refused(
                        "This address does not say which drawer the document is in.",
                    );
                }
                Self::Document(doc.clone(), reference.key().clone())
            }
            _ => Self::Waiting,
        }
    }
}

pub(super) fn document(documents: Documents) -> Element {
    let place = use_context::<Place>();
    use_pane_rack(rsx! { PresentationSlot { reference: documents.navigation_rack.clone() } });
    let page = use_hook(|| Rc::new(Page::of(place.address())));
    let openers = documents.openers.as_ref().map(use_rows);
    match &*page {
        Page::Waiting => notice("Document", Status::Info, "Open a document from a link."),
        Page::Refused(reason) => notice("Document", Status::Danger, reason),
        Page::Document(doc, key) => {
            let row = openers
                .as_ref()
                .and_then(|rows| rows.iter().find(|row| row.key == key.tag().as_str()));
            let Some(row) = row else {
                return notice(
                    "Document",
                    Status::Info,
                    "Nothing on this device can show this address yet.",
                );
            };
            rsx! {
                OpenDocument {
                    title: row.value.title.clone(),
                    reference: row.links[row.value.view.index()].clone(),
                    doc: doc.clone(),
                    datum: key.clone(),
                }
            }
        }
    }
}

/// A page that has only something to say.
fn notice(title: &str, status: Status, text: &str) -> Element {
    rsx! {
        PanelPage { app_bar: rsx! { AppBar { title } },
            Alert { status, "{text}" }
        }
    }
}

/// The opener that matches the address, offering to mount it. The guest is not started by the
/// address alone: a press on "Open with" hands it the document.
#[component]
fn OpenDocument(title: String, reference: Capability, doc: DocId, datum: DatumKey) -> Element {
    let mut opened = use_signal(|| false);
    if !opened() {
        let trailing = rsx! {
            Button {
                variant: ButtonVariant::Primary,
                onclick: move |()| opened.set(true),
                "Open with {title}"
            }
        };
        return rsx! {
            PanelPage { app_bar: rsx! { AppBar { title: title.clone(), trailing } },
                ""
            }
        };
    }
    let props = PropValue::encode(
        &OpenedDocument {
            document: doc.to_string(),
            datum: datum.to_string(),
        },
        Vec::new(),
    );
    let body = match props {
        Ok(props) => rsx! { Viewer { reference, props, title: title.clone() } },
        Err(error) => rsx! {
            Alert { status: Status::Danger, "This document cannot be opened here: {error}." }
        },
    };
    rsx! {
        PanelPage { app_bar: rsx! { AppBar { title } },
            {body}
        }
    }
}

/// Mounts the opener's view, or says why its provider cannot open and points to Settings. The
/// panel page around it owns the app bar, so the opener view renders content only.
#[component]
fn Viewer(reference: Capability, props: PropValue, title: String) -> Element {
    match use_ref_status(&reference).blocked_reason() {
        None => rsx! { PresentationSlot { reference, props } },
        Some(reason) => rsx! {
            Alert {
                status: Status::Info,
                "{title} cannot open: {reason}. You can turn it on in Settings."
            }
        },
    }
}
