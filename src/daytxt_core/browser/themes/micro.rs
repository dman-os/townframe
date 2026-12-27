//! Themes as a built-in of the shell: the library of looks, and the page of one theme.
//!
//! Three acts are kept apart. Applying a theme restyles this device and stores nothing in Cabinet.
//! Saving stores a theme and restyles nothing. Sharing is Cabinet's, because a theme is a drawer.
//! The editor itself is Theme Lab, which this mounts and hands one theme at a time: the lab names
//! no drawer and holds no access, so what it asks to save is written here, under this micro's reach.
//!
//! It holds the operator's port, so it is locked and native, and publishes nothing but its view.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use big_cabinet_core::drawer::node::DrawerRef;
use clay_mdk::Capability;
use clay_mdk::Collection;
use clay_mdk::ComponentDecl;
use clay_mdk::Context;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroId;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::PackageDecl;
use clay_mdk::Sidecar;
use clay_mdk::host::factory;
use clay_node::Operator;
use micro_shell_manifest as shell;
use micro_shell_manifest::Panel;
use micro_shell_manifest::ShellPanels;
use micro_shell_manifest::Socket;
use micro_theme_lab_manifest::Editor;
use micro_theme_lab_manifest::Editors;

use super::view;
use crate::InstalledMicro;
use crate::browser::BrowserHost;
use crate::browser::Session;

pub const ID: &str = "dayframe.themes";
pub const VIEW: &str = "library";

struct Themes;

impl PackageDecl for Themes {
    const ID: &'static str = ID;
    const VERSION: u32 = 1;
    const AUTHORITY: &'static str = "org.example.dayframe.themes";
}

struct LibraryView;

impl ComponentDecl for LibraryView {
    const NAME: &'static str = VIEW;
}

fn manifest() -> MicroManifest {
    ManifestBuilder::new()
        .view::<LibraryView>()
        .requires(
            shell::NAVIGATION_RACK,
            shell::NAVIGATION_RACK_CONTRACT,
            Necessity::Required,
        )
        // Without the lab the library still lists, shows and applies themes.
        .reads::<Editors>("editors", Necessity::Optional)
        .writes::<ShellPanels>("panels", Necessity::Required)
        .contributes::<ShellPanels>("panel", ID, |at| Panel {
            title: "Themes".into(),
            sockets: vec![Socket::List],
            content: at.own::<LibraryView>(),
            details: None,
            home: false,
        })
        .build()
}

/// A theme that is not stored yet: what the editor of a new theme starts from.
#[derive(Clone, PartialEq)]
pub(super) struct Seed {
    pub title: String,
    pub css: String,
}

/// What outlives an activation: the shell stops a micro none of whose panels is shown.
#[derive(Default)]
pub(super) struct Kept {
    /// What "New theme" was last asked to start from.
    pub seed: RefCell<Option<Seed>>,
    /// A drawer founded for a theme that then failed to be written into it. The next save uses it
    /// instead of leaving another empty one behind.
    pub founded: RefCell<Option<DrawerRef>>,
}

/// The running micro, shared by its mounts. Two are equal when they are one activation.
#[derive(Clone)]
pub(super) struct Library(pub Rc<Inner>);

pub(super) struct Inner {
    pub context: Context,
    pub session: Session,
    pub navigation_rack: Capability,
    pub editors: Option<Collection<String, Editor>>,
    pub kept: Rc<Kept>,
}

impl PartialEq for Library {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }
}

impl std::ops::Deref for Library {
    type Target = Inner;

    fn deref(&self) -> &Inner {
        &self.0
    }
}

/// The themes of the node behind `operator`, as a built-in every host installs.
pub fn micro(operator: Operator, host: BrowserHost) -> InstalledMicro {
    InstalledMicro {
        locked: true,
        ..InstalledMicro::new(
            MicroId::local(ID),
            Sidecar::of::<Themes>(manifest()),
            move |id, resources, bindings| {
                let kept = Rc::<Kept>::default();
                let host = host.clone();
                let operator = operator.clone();
                factory(resources, id, manifest(), bindings, move |context| {
                    let session = Session::new(
                        operator.clone(),
                        Arc::clone(&host.spawn),
                        Arc::clone(&host.sleep),
                    );
                    let kept = Rc::clone(&kept);
                    async move {
                        let library = Library(Rc::new(Inner {
                            session,
                            navigation_rack: context
                                .require(shell::NAVIGATION_RACK)
                                .expect("a required binding is always resolved")
                                .clone(),
                            editors: context.collection::<Editors>(),
                            kept,
                            context: context.clone(),
                        }));
                        context.publish::<LibraryView>(move || view::library(library.clone()))
                    }
                })
            },
        )
    }
}
