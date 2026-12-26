//! Engine-neutral declarations of the Lab micro: the claytxt lane's experiments, one panel.
//! The lab publishes one presentation and declares one row into the `layout.panels`
//! collection, whose link is a lazy endpoint to that presentation, so the layout lists
//! the panel without starting the lab. The standalone Clay sidecar describes that presentation
//! and collection contribution. Node access is declared on the cartridge envelope, not in the
//! sidecar: [`node_access`] (feature `authoring`) is the envelope's `permbinds` and `micro.uses`,
//! which `examples/author_cartridge.rs` and a host that installs the bundled Lab both set.
use clay_mdk::ComponentDecl;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::PackageDecl;
use clay_mdk::Sidecar;
use micro_layout_manifest::LayoutPanels;
use micro_layout_manifest::Panel;

pub const ID: &str = "dayframe.lab";
pub const PACKAGE_VERSION: u32 = 2;
/// The NSID prefix the lab holds. It declares no contracts yet; the prefix is what its future
/// calls and schemas will lie under.
pub const AUTHORITY: &str = "org.example.dayframe.lab";
/// The lab's one presentation: the list of experiments and whichever one is open.
pub const VIEW: &str = "view";
/// The local binding name under which the lab contributes its layout panel.
pub const PANELS_BINDING: &str = "panels";
/// The datum the Lab's drawer experiment keeps: one note per document, under [`NOTE_KEY`].
pub const NOTE: &str = "org.example.note";
/// The datum key of a note document's one [`NOTE`].
pub const NOTE_KEY: &str = "org.example.note/main";

/// The lab package's identity.
pub struct Lab;

impl PackageDecl for Lab {
    const ID: &'static str = ID;
    const VERSION: u32 = PACKAGE_VERSION;
    const AUTHORITY: &'static str = AUTHORITY;
}

/// The lab's presentation, published as [`VIEW`].
pub struct LabView;

impl ComponentDecl for LabView {
    const NAME: &'static str = VIEW;
    const PARTS: &'static [&'static str] = &["lab-experiment"];
}

pub fn manifest() -> MicroManifest {
    ManifestBuilder::new()
        .view::<LabView>()
        .writes::<LayoutPanels>(PANELS_BINDING, Necessity::Optional)
        .contributes::<LayoutPanels>("layout-panel", ID, |at| Panel {
            title: "Lab".into(),
            content: at.own::<LabView>(),
        })
        .build()
}

/// The lab package as its sidecar carries it: identity, authority and manifest.
pub fn sidecar() -> Sidecar {
    Sidecar::of::<Lab>(manifest())
}

/// What the Lab asks of a node, as its cartridge envelope declares it: `permbinds`, and the
/// `micro.uses` that take every one of them. Declaring grants nothing: each entry is live only
/// once the operator grants it, and the Lab's other experiments run without any of them, so all
/// are optional.
#[cfg(feature = "authoring")]
pub struct NodeAccess {
    pub permbinds: std::collections::BTreeMap<String, big_cartridges_core::Permbind>,
    pub uses: std::collections::BTreeMap<String, big_cartridges_core::RoutineUse>,
}

/// The Lab's [`NodeAccess`]. The drawer experiment creates, joins, shares and revokes drawers and
/// edits notes in them, so it declares:
///
/// - `steward`: every drawer the node holds, including ones it joins later (unstable, wildcard);
/// - `drawers`: single drawers the operator picks, read and write, for an operator who withholds
///   the steward;
/// - `notes`: the [`NOTE`] datum, which with a drawer handle is what admits `readDatums` and
///   `writeDatums`;
/// - one `#method` permbind per node method the experiment calls, keyed by the method's name.
#[cfg(feature = "authoring")]
pub fn node_access() -> NodeAccess {
    use big_cabinet_core::datum::Nsid;
    use big_cabinet_core::doc;
    use big_cabinet_core::drawer::service;
    use big_cartridges_core::Necessity;
    use big_cartridges_core::Permbind;
    use big_cartridges_core::PermbindDatum;
    use big_cartridges_core::PermbindDrawers;
    use big_cartridges_core::PermbindMethod;
    use big_cartridges_core::PermbindUnstableDrawerSteward;
    use big_cartridges_core::RoutineUse;
    use method_core::Method;

    let methods = [
        (
            service::ListDrawers::XRPC,
            "List the drawers shared with Lab",
        ),
        (service::CreateDrawer::XRPC, "Create a drawer"),
        (
            service::IssueInvite::XRPC,
            "Make an invite link for a drawer",
        ),
        (
            service::ListInvites::XRPC,
            "See who asked to join a drawer and who was admitted",
        ),
        (
            service::ManageInvite::XRPC,
            "Admit or reject a request to join a drawer",
        ),
        (service::OpenInvite::XRPC, "Preview an invite link"),
        (
            service::SubmitInviteBid::XRPC,
            "Ask to join a drawer through an invite link",
        ),
        (
            service::ChangeMembers::XRPC,
            "Remove a member from a drawer",
        ),
        (service::ListMembers::XRPC, "List who is in a drawer"),
        (doc::CreateDoc::XRPC, "Add a note document to a drawer"),
        (
            service::DismissDrawer::XRPC,
            "Forget a drawer this device lost access to",
        ),
        (doc::ReadDatums::XRPC, "Read notes"),
        (doc::WriteDatums::XRPC, "Write notes"),
        (doc::PollDatums::XRPC, "Follow changes to notes"),
    ];
    let mut access = NodeAccess {
        permbinds: [
            (
                "steward".to_owned(),
                Permbind::UnstableDrawerSteward(PermbindUnstableDrawerSteward {
                    description: "Every drawer on this node, and the ones it joins later".into(),
                    extra: Default::default(),
                }),
            ),
            (
                "drawers".to_owned(),
                Permbind::Drawers(PermbindDrawers {
                    description: "Drawers Lab may read and edit".into(),
                    resolution: Default::default(),
                    read: Some(Necessity::Optional),
                    write: Some(Necessity::Optional),
                    create: None,
                    delete: None,
                    extra: Default::default(),
                }),
            ),
            (
                "notes".to_owned(),
                Permbind::Datum(PermbindDatum {
                    nsid: Nsid::literal(NOTE),
                    description: "Notes in those drawers".into(),
                    read: Some(Necessity::Optional),
                    write: Some(Necessity::Optional),
                    create: Some(Necessity::Optional),
                    delete: None,
                    extra: Default::default(),
                }),
            ),
        ]
        .into(),
        uses: [
            ("steward".to_owned(), RoutineUse::default()),
            (
                "drawers".to_owned(),
                RoutineUse {
                    read: true,
                    write: true,
                    ..Default::default()
                },
            ),
            (
                "notes".to_owned(),
                RoutineUse {
                    read: true,
                    write: true,
                    create: true,
                    ..Default::default()
                },
            ),
        ]
        .into(),
    };
    for (method, description) in methods {
        let (_, name) = method
            .nsid
            .rsplit_once('.')
            .expect("a method NSID has a name segment");
        access.permbinds.insert(
            name.to_owned(),
            Permbind::Method(PermbindMethod {
                nsid: Nsid::literal(method.nsid),
                description: description.into(),
                necessity: Necessity::Optional,
                min_revision: None,
                extra: Default::default(),
            }),
        );
        access.uses.insert(name.to_owned(), RoutineUse::default());
    }
    access
}

#[cfg(test)]
mod tests {
    use super::*;

    // The manifest is wire data (ADR 030 §11); the snapshot follows the current shape so drift
    // is a reviewable diff.
    #[test]
    fn manifest_wire_shape_is_reviewable() {
        insta::assert_yaml_snapshot!(sidecar());
    }

    // What the Lab asks of a node is what an operator is asked to consent to, so a change to it
    // is a reviewable diff too. Every declared permbind is taken by the micro: an unused one
    // would be consent asked for nothing.
    #[cfg(feature = "authoring")]
    #[test]
    fn node_access_is_reviewable_and_every_permbind_is_used() {
        let access = node_access();
        assert!(access.permbinds.keys().eq(access.uses.keys()));
        insta::assert_yaml_snapshot!(serde_json::json!({
            "permbinds": access.permbinds,
            "uses": access.uses,
        }));
    }
}
