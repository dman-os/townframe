//! Engine-neutral declarations of the intxt micro: one panel that reads the sessions shared into
//! intxt drawers, with View source over the accepted records, and browses forge changes. It
//! publishes its panel presentation and the addressed document presentation, contributes its row
//! into the shell's `panels` collection and its opener into the shell's `openers` collection, each
//! lazy so the sidebar lists the panel and the shell finds the opener without starting the micro.
//! Node access is declared on the cartridge envelope, not in the sidecar: [`node_access`]
//! (feature `authoring`) is the envelope's `permbinds` and `micro.uses`, which the shell sets
//! when it installs the bundled micro on the node. The micro itself holds no `#net` grant or
//! forge token; it only calls the forge service's typed read methods and the node's Cabinet
//! reads.
use clay_mdk::ComponentDecl;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::PackageDecl;
use clay_mdk::ParameterizedView;
use clay_mdk::Sidecar;
use clay_mdk::ValueSchema;
use micro_shell_manifest::OPENERS_BINDING;
pub use micro_shell_manifest::OpenedDocument;
use micro_shell_manifest::Opener;
use micro_shell_manifest::Openers;
use micro_shell_manifest::Panel;
use micro_shell_manifest::ShellPanels;
use micro_shell_manifest::Socket;
use serde_json::json;

pub const ID: &str = "dayframe.intxt";
/// A host upgrades an installed bundled package only when this changes, so a change to what the
/// bundled guest shows or declares has to raise it.
pub const PACKAGE_VERSION: u32 = 5;
/// The NSID prefix intxt holds. It declares no methods or schemas yet; future intxt records and
/// composition calls lie under this authority.
pub const AUTHORITY: &str = "org.example.dayframe.intxt";
/// The intxt presentation: the shared sessions it opens on, and the forge browser.
pub const VIEW: &str = "view";
/// The addressed document presentation: one intxt opened by document and datum.
pub const DOCUMENT_VIEW: &str = "document";
/// The schema NSID of the inputs [`DOCUMENT_VIEW`] takes. Like every NSID intxt declares it lies
/// under [`AUTHORITY`], as manifest validation requires.
pub const DOCUMENT_INPUTS: &str = "org.example.dayframe.intxt.documentInputs";
/// The local binding name under which intxt contributes its shell panel.
pub const PANELS_BINDING: &str = "panels";
/// The local binding name under which intxt requires the shell's navigation rack, for its panel's
/// pages to place.
pub const SHELL_NAVIGATION_RACK: &str = micro_shell_manifest::NAVIGATION_RACK;

/// The forge service's two read procedures, as intxt calls them on the node.
pub const FORGE_LIST: &str = "org.example.forges.listPullRequests";
pub const FORGE_GET: &str = "org.example.forges.getPullRequest";
/// The permbind binding names the forge method permbinds are keyed by.
pub const FORGE_LIST_BINDING: &str = "listPullRequests";
pub const FORGE_GET_BINDING: &str = "getPullRequest";

/// The Cabinet methods the session reader calls, keyed by the binding names the manifest uses.
pub const DRAWERS_LIST_BINDING: &str = "listDrawers";
pub const DATUMS_READ_BINDING: &str = "readDatums";
pub const DATUMS_LIST_BINDING: &str = "listDatums";

/// The intxt records the reader may read from an operator-granted drawer.
pub const RECORD_INTXT: &str = "org.example.intxt";
pub const RECORD_TITLE: &str = "org.example.intxt.title";
pub const RECORD_BODY: &str = "org.example.intxt.body";
pub const RECORD_SESSION: &str = "org.example.intxt.work.agentSession";
pub const RECORD_TURN: &str = "org.example.intxt.work.promptTurn";
pub const RECORD_SESSION_ENTRY: &str = "org.example.intxt.work.sessionEntry";
pub const RECORD_COMMIT_ENTRY: &str = "org.example.intxt.work.gitCommitEntry";
pub const RECORD_COMMIT: &str = "org.example.intxt.work.gitCommit";
pub const RECORD_BLOB: &str = "org.example.daybook.blob";

/// The intxt package's identity.
pub struct Intxt;

impl PackageDecl for Intxt {
    const ID: &'static str = ID;
    const VERSION: u32 = PACKAGE_VERSION;
    const AUTHORITY: &'static str = AUTHORITY;
}

/// The intxt presentation, published as [`VIEW`].
pub struct IntxtView;

impl ComponentDecl for IntxtView {
    const NAME: &'static str = VIEW;
    /// The names the presentation emits for a stylesheet to reach: the list of changes and one
    /// change's row.
    const PARTS: &'static [&'static str] = &["intxt-changes", "intxt-change"];
}

/// One intxt addressed by its index document and datum, published as [`DOCUMENT_VIEW`].
pub struct IntxtDocument;

impl ComponentDecl for IntxtDocument {
    const NAME: &'static str = DOCUMENT_VIEW;
    const PROPS_SCHEMA: Option<&'static str> = Some(DOCUMENT_INPUTS);
}

impl ParameterizedView for IntxtDocument {
    type Props = OpenedDocument;
}

pub fn manifest() -> MicroManifest {
    ManifestBuilder::new()
        .view::<IntxtView>()
        .view::<IntxtDocument>()
        .schema(ValueSchema::main(
            DOCUMENT_INPUTS,
            json!({
                "type": "object",
                "required": ["document", "datum"],
                "properties": {
                    "document": {"type": "string"},
                    "datum": {"type": "string"}
                }
            }),
            [],
        ))
        .requires(
            SHELL_NAVIGATION_RACK,
            micro_shell_manifest::NAVIGATION_RACK_CONTRACT,
            Necessity::Required,
        )
        .writes::<ShellPanels>(PANELS_BINDING, Necessity::Required)
        .contributes::<ShellPanels>("panel", ID, |at| Panel {
            title: "Intxts".into(),
            sockets: vec![Socket::List],
            content: at.own::<IntxtView>(),
            details: None,
            home: false,
        })
        .writes::<Openers>(OPENERS_BINDING, Necessity::Optional)
        .contributes::<Openers>("opener", RECORD_INTXT, |at| Opener {
            title: "Intxt".into(),
            view: at.own::<IntxtDocument>(),
        })
        .build()
}

/// The intxt package as its sidecar carries it: identity, authority and manifest.
pub fn sidecar() -> Sidecar {
    Sidecar::of::<Intxt>(manifest())
}

/// What intxt asks of a node, as its cartridge envelope declares it: one `#method` permbind per
/// forge and Cabinet read, one optional drawer read, and read-only `#datum` permbinds for the
/// public intxt records it shows. Declaring grants nothing: the operator grants each in
/// Settings, under Node access. Intxt itself declares no `#net` permbind; only the forge service
/// reaches the network.
#[cfg(feature = "authoring")]
pub struct NodeAccess {
    pub permbinds: std::collections::BTreeMap<String, big_cartridges_core::Permbind>,
    pub uses: std::collections::BTreeMap<String, big_cartridges_core::RoutineUse>,
}

#[cfg(feature = "authoring")]
pub fn node_access() -> NodeAccess {
    use big_cabinet_core::datum::Nsid;
    use big_cabinet_core::doc;
    use big_cabinet_core::drawer::service;
    use big_cartridges_core::Necessity;
    use big_cartridges_core::Permbind;
    use big_cartridges_core::PermbindDrawers;
    use big_cartridges_core::PermbindMethod;
    use big_cartridges_core::RoutineUse;
    use method_core::Method;

    let methods = [
        (
            FORGE_LIST_BINDING,
            FORGE_LIST,
            "List open changes from the forge",
        ),
        (
            FORGE_GET_BINDING,
            FORGE_GET,
            "Read one change's details, commits and files",
        ),
        (
            DRAWERS_LIST_BINDING,
            service::ListDrawers::XRPC.nsid,
            "List the intxt drawers shared with Intxt",
        ),
        (
            DATUMS_READ_BINDING,
            doc::ReadDatums::XRPC.nsid,
            "Read an intxt's published records",
        ),
        (
            DATUMS_LIST_BINDING,
            doc::ListDatums::XRPC.nsid,
            "Find an intxt's turns and commits",
        ),
    ];
    let records = [
        (RECORD_INTXT, "Intxt markers"),
        (RECORD_TITLE, "Intxt titles and descriptions"),
        (RECORD_BODY, "Intxt entry order"),
        (RECORD_SESSION, "Agent session headers"),
        (RECORD_TURN, "Agent session prompt turns"),
        (RECORD_SESSION_ENTRY, "Session entries"),
        (RECORD_COMMIT_ENTRY, "Commit range entries"),
        (RECORD_COMMIT, "Commit metadata"),
        (RECORD_BLOB, "Published patch blobs"),
    ];
    let reads = RoutineUse {
        read: true,
        ..Default::default()
    };
    let mut access = NodeAccess {
        permbinds: [(
            "drawers".to_owned(),
            Permbind::Drawers(PermbindDrawers {
                description: "Intxt drawers Intxt may read".into(),
                resolution: Default::default(),
                read: Some(Necessity::Optional),
                write: None,
                create: None,
                delete: None,
                extra: Default::default(),
            }),
        )]
        .into(),
        uses: [("drawers".to_owned(), reads.clone())].into(),
    };
    for (tag, description) in records {
        access
            .permbinds
            .insert(tag.to_owned(), datum_permbind(tag, description));
        access.uses.insert(tag.to_owned(), reads.clone());
    }
    for (binding, nsid, description) in methods {
        access.permbinds.insert(
            binding.to_owned(),
            Permbind::Method(PermbindMethod {
                nsid: Nsid::literal(nsid),
                description: description.into(),
                necessity: Necessity::Optional,
                min_revision: None,
                extra: Default::default(),
            }),
        );
        access
            .uses
            .insert(binding.to_owned(), RoutineUse::default());
    }
    access
}

#[cfg(feature = "authoring")]
fn datum_permbind(tag: &'static str, description: &'static str) -> big_cartridges_core::Permbind {
    use big_cabinet_core::datum::Nsid;
    use big_cartridges_core::Necessity;
    use big_cartridges_core::Permbind;
    use big_cartridges_core::PermbindDatum;
    Permbind::Datum(PermbindDatum {
        nsid: Nsid::literal(tag),
        description: description.into(),
        read: Some(Necessity::Optional),
        write: None,
        create: None,
        delete: None,
        extra: Default::default(),
    })
}

#[cfg(test)]
mod tests {
    use clay_mdk::host::declared_rows;

    use super::*;

    #[test]
    fn manifest_wire_shape_is_reviewable() {
        insta::assert_yaml_snapshot!(sidecar());
    }

    #[test]
    fn the_manifest_declares_the_panel_opener_and_addressed_document_inputs() {
        let sidecar = sidecar();
        sidecar.validate().unwrap();
        let rows = declared_rows(&clay_mdk::MicroId::local(ID), &sidecar).unwrap();
        assert_eq!(
            rows.keys().map(String::as_str).collect::<Vec<_>>(),
            [OPENERS_BINDING, PANELS_BINDING]
        );
        assert_eq!(IntxtDocument::PROPS_SCHEMA, Some(DOCUMENT_INPUTS));
        assert!(
            sidecar
                .manifest
                .schemas
                .iter()
                .any(|schema| schema.id.as_str() == DOCUMENT_INPUTS),
            "the addressed view's inputs schema is declared"
        );
        let opener = sidecar
            .manifest
            .contributions
            .iter()
            .find(|contribution| contribution.binding == OPENERS_BINDING)
            .expect("the opener contribution is declared");
        assert_eq!(opener.key, RECORD_INTXT);
        let panel = sidecar
            .manifest
            .contributions
            .iter()
            .find(|contribution| contribution.binding == PANELS_BINDING)
            .expect("the shell panel contribution is declared");
        assert_eq!(panel.key, ID);
        let shell_panel: Panel = serde_json::from_value(panel.value.clone()).unwrap();
        assert_eq!(shell_panel.title, "Intxts");
        assert_eq!(shell_panel.sockets, [Socket::List]);
    }

    #[cfg(feature = "authoring")]
    #[test]
    fn node_access_is_reviewable_and_every_permbind_is_used() {
        let access = node_access();
        assert!(access.permbinds.keys().eq(access.uses.keys()));
        assert_eq!(
            access
                .permbinds
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            [
                "drawers",
                FORGE_GET_BINDING,
                DATUMS_LIST_BINDING,
                DRAWERS_LIST_BINDING,
                FORGE_LIST_BINDING,
                RECORD_BLOB,
                RECORD_INTXT,
                RECORD_BODY,
                RECORD_TITLE,
                RECORD_SESSION,
                RECORD_COMMIT,
                RECORD_COMMIT_ENTRY,
                RECORD_TURN,
                RECORD_SESSION_ENTRY,
                DATUMS_READ_BINDING,
            ]
        );
        insta::assert_yaml_snapshot!(serde_json::json!({
            "permbinds": access.permbinds,
            "uses": access.uses,
        }));
    }
}
