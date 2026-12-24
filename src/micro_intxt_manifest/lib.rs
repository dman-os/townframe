//! Engine-neutral declarations of the intxt micro: one panel that reads the sessions shared into
//! intxt drawers, with View source over the accepted records, and browses forge changes. It
//! publishes one presentation and declares one row into the `layout.panels` collection, whose
//! link is a lazy endpoint to that presentation, so the layout lists the panel without starting
//! it. Node access is declared on the cartridge envelope, not in the sidecar: [`node_access`]
//! (feature `authoring`) is the envelope's `permbinds` and `micro.uses`, which the shell sets
//! when it installs the bundled micro on the node. The micro itself holds no `#net` grant or
//! forge token; it only calls the forge service's typed read methods and the node's Cabinet
//! reads.
use clay_mdk::ComponentDecl;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::PackageDecl;
use clay_mdk::Sidecar;
use micro_layout_manifest::LayoutPanels;
use micro_layout_manifest::Panel;

pub const ID: &str = "dayframe.intxt";
/// A host upgrades an installed bundled package only when this changes, so a change to what the
/// bundled guest shows or declares has to raise it.
pub const PACKAGE_VERSION: u32 = 2;
/// The NSID prefix intxt holds. It declares no methods or schemas yet; future intxt records and
/// composition calls lie under this authority.
pub const AUTHORITY: &str = "org.example.dayframe.intxt";
/// The intxt presentation: the shared sessions it opens on, and the forge browser.
pub const VIEW: &str = "view";
/// The local binding name under which intxt contributes its layout panel.
pub const PANELS_BINDING: &str = "panels";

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

pub fn manifest() -> MicroManifest {
    ManifestBuilder::new()
        .view::<IntxtView>()
        .writes::<LayoutPanels>(PANELS_BINDING, Necessity::Optional)
        .contributes::<LayoutPanels>("layout-panel", ID, |at| Panel {
            title: "Intxt".into(),
            content: at.own::<IntxtView>(),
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
    let mut access = NodeAccess {
        permbinds: [
            (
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
            ),
            (
                RECORD_INTXT.to_owned(),
                datum_permbind(RECORD_INTXT, "Intxt markers"),
            ),
            (
                RECORD_TITLE.to_owned(),
                datum_permbind(RECORD_TITLE, "Intxt titles and descriptions"),
            ),
            (
                RECORD_BODY.to_owned(),
                datum_permbind(RECORD_BODY, "Intxt entry order"),
            ),
            (
                RECORD_SESSION.to_owned(),
                datum_permbind(RECORD_SESSION, "Agent session headers"),
            ),
            (
                RECORD_TURN.to_owned(),
                datum_permbind(RECORD_TURN, "Agent session prompt turns"),
            ),
            (
                RECORD_SESSION_ENTRY.to_owned(),
                datum_permbind(RECORD_SESSION_ENTRY, "Session entries"),
            ),
            (
                RECORD_COMMIT_ENTRY.to_owned(),
                datum_permbind(RECORD_COMMIT_ENTRY, "Commit range entries"),
            ),
            (
                RECORD_COMMIT.to_owned(),
                datum_permbind(RECORD_COMMIT, "Commit metadata"),
            ),
            (
                RECORD_BLOB.to_owned(),
                datum_permbind(RECORD_BLOB, "Published patch blobs"),
            ),
        ]
        .into(),
        uses: [
            (
                "drawers".to_owned(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
            (
                RECORD_INTXT.to_owned(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
            (
                RECORD_TITLE.to_owned(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
            (
                RECORD_BODY.to_owned(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
            (
                RECORD_SESSION.to_owned(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
            (
                RECORD_TURN.to_owned(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
            (
                RECORD_SESSION_ENTRY.to_owned(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
            (
                RECORD_COMMIT_ENTRY.to_owned(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
            (
                RECORD_COMMIT.to_owned(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
            (
                RECORD_BLOB.to_owned(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
        ]
        .into(),
    };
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
    use super::*;

    #[test]
    fn manifest_wire_shape_is_reviewable() {
        insta::assert_yaml_snapshot!(sidecar());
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
