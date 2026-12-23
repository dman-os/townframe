//! Engine-neutral declarations of the intxt micro: the first intxt application, one panel that
//! browses forge changes and reads their commits and patches. It publishes one presentation and
//! declares one row into the `layout.panels` collection, whose link is a lazy endpoint to that
//! presentation, so the layout lists the panel without starting it. Node access is declared on
//! the cartridge envelope, not in the sidecar: [`node_access`] (feature `authoring`) is the
//! envelope's `permbinds` and `micro.uses`, which the shell sets when it installs the bundled
//! micro on the node. The micro itself holds no `#net` grant or forge token; it only calls the
//! forge service's typed read methods.
use clay_mdk::ComponentDecl;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::PackageDecl;
use clay_mdk::Sidecar;
use micro_layout_manifest::LayoutPanels;
use micro_layout_manifest::Panel;

pub const ID: &str = "dayframe.intxt";
pub const PACKAGE_VERSION: u32 = 1;
/// The NSID prefix intxt holds. It declares no methods or schemas yet; future intxt records and
/// composition calls lie under this authority.
pub const AUTHORITY: &str = "org.example.dayframe.intxt";
/// The intxt presentation: browse open changes, open one, and read its commits and files.
pub const VIEW: &str = "view";
/// The local binding name under which intxt contributes its layout panel.
pub const PANELS_BINDING: &str = "panels";

/// The forge service's two read procedures, as intxt calls them on the node.
pub const FORGE_LIST: &str = "org.example.forges.listPullRequests";
pub const FORGE_GET: &str = "org.example.forges.getPullRequest";
/// The permbind binding names the forge method permbinds are keyed by.
pub const FORGE_LIST_BINDING: &str = "listPullRequests";
pub const FORGE_GET_BINDING: &str = "getPullRequest";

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
/// forge read, taken by the micro. Declaring grants nothing: the operator grants each in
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
    use big_cartridges_core::Necessity;
    use big_cartridges_core::Permbind;
    use big_cartridges_core::PermbindMethod;
    use big_cartridges_core::RoutineUse;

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
    ];
    let mut access = NodeAccess {
        permbinds: Default::default(),
        uses: Default::default(),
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
            access.permbinds.keys().collect::<Vec<_>>(),
            [FORGE_GET_BINDING, FORGE_LIST_BINDING]
        );
        insta::assert_yaml_snapshot!(serde_json::json!({
            "permbinds": access.permbinds,
            "uses": access.uses,
        }));
    }
}
