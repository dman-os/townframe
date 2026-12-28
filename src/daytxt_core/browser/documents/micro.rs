//! The documents panel as a built-in of the shell: its manifest and activation.

use std::rc::Rc;

use clay_mdk::Capability;
use clay_mdk::Collection;
use clay_mdk::ComponentDecl;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroId;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::PackageDecl;
use clay_mdk::Sidecar;
use clay_mdk::host::factory;
use micro_shell_manifest as shell;
use micro_shell_manifest::OPENERS_BINDING;
use micro_shell_manifest::Opener;
use micro_shell_manifest::Openers;
use micro_shell_manifest::Panel;
use micro_shell_manifest::ShellPanels;
use micro_shell_manifest::Socket;

use super::view;
use crate::InstalledMicro;

pub const ID: &str = "dayframe.documents";
pub const VIEW: &str = "document";

struct DocumentsPackage;

impl PackageDecl for DocumentsPackage {
    const ID: &'static str = ID;
    const VERSION: u32 = 1;
    const AUTHORITY: &'static str = "org.example.dayframe.documents";
}

struct DocumentView;

impl ComponentDecl for DocumentView {
    const NAME: &'static str = VIEW;
}

fn manifest() -> MicroManifest {
    ManifestBuilder::new()
        .view::<DocumentView>()
        .requires(
            shell::NAVIGATION_RACK,
            shell::NAVIGATION_RACK_CONTRACT,
            Necessity::Required,
        )
        // Without any opener the panel still reports that nothing here can show an address.
        .reads::<Openers>(OPENERS_BINDING, Necessity::Optional)
        .writes::<ShellPanels>("panels", Necessity::Required)
        .contributes::<ShellPanels>("panel", ID, |at| Panel {
            title: "Document".into(),
            sockets: vec![Socket::List],
            content: at.own::<DocumentView>(),
            details: None,
            home: false,
        })
        .build()
}

/// The running micro, shared by its mounts. Two are equal when they are one activation.
#[derive(Clone)]
pub(super) struct Documents(pub Rc<Inner>);

pub(super) struct Inner {
    pub navigation_rack: Capability,
    pub openers: Option<Collection<String, Opener>>,
}

impl PartialEq for Documents {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }
}

impl std::ops::Deref for Documents {
    type Target = Inner;

    fn deref(&self) -> &Inner {
        &self.0
    }
}

/// The documents panel, a built-in every host installs.
pub fn micro() -> InstalledMicro {
    InstalledMicro {
        locked: true,
        ..InstalledMicro::new(
            MicroId::local(ID),
            Sidecar::of::<DocumentsPackage>(manifest()),
            move |id, resources, bindings| {
                factory(
                    resources,
                    id,
                    manifest(),
                    bindings,
                    move |context| async move {
                        let documents = Documents(Rc::new(Inner {
                            navigation_rack: context
                                .require(shell::NAVIGATION_RACK)
                                .expect("a required binding is always resolved")
                                .clone(),
                            openers: context.collection::<Openers>(),
                        }));
                        context.publish::<DocumentView>(move || view::document(documents.clone()))
                    },
                )
            },
        )
    }
}
