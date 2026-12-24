//! Engine-neutral declarations of the Slides micro: a throwaway presentation viewer and editor
//! whose deck is one Lab note document (`org.example.note/main`) holding an HTML document. Each
//! top-level `<section>` of the document is a slide and a `<style>` inside it is the deck's CSS;
//! the micro renders that HTML as real DOM on Blitz and in the browser, so the point is showing
//! DOM + CSS laid out by the host, not an embedded page. The micro is the only code in the
//! deck: content carries no scripts. Node access is declared on the cartridge envelope, not the
//! sidecar: [`node_access`] (feature `authoring`) is what the shell sets when it installs the
//! bundled micro on the node.
use clay_mdk::ComponentDecl;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::PackageDecl;
use clay_mdk::Sidecar;
use micro_layout_manifest::LayoutPanels;
use micro_layout_manifest::Panel;

pub const ID: &str = "dayframe.slides";
pub const PACKAGE_VERSION: u32 = 2;
pub const AUTHORITY: &str = "org.example.dayframe.slides";
/// The slides presentation: the deck's current slide, or its source in the editor.
pub const VIEW: &str = "view";
pub const PANELS_BINDING: &str = "panels";

/// The slides package's identity.
pub struct Slides;

impl PackageDecl for Slides {
    const ID: &'static str = ID;
    const VERSION: u32 = PACKAGE_VERSION;
    const AUTHORITY: &'static str = AUTHORITY;
}

pub struct SlidesView;

impl ComponentDecl for SlidesView {
    const NAME: &'static str = VIEW;
    const PARTS: &'static [&'static str] = &["slides-stage"];
}

pub fn manifest() -> MicroManifest {
    ManifestBuilder::new()
        .view::<SlidesView>()
        .writes::<LayoutPanels>(PANELS_BINDING, Necessity::Optional)
        .contributes::<LayoutPanels>("layout-panel", ID, |at| Panel {
            title: "Slides".into(),
            content: at.own::<SlidesView>(),
        })
        .build()
}

pub fn sidecar() -> Sidecar {
    Sidecar::of::<Slides>(manifest())
}

/// What Slides asks of a node: every drawer it holds or the ones it names, the Lab's note datum
/// (a deck is one note document), and the four methods it reads and writes a deck with.
/// Declaring grants nothing.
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
    use big_cartridges_core::PermbindDatum;
    use big_cartridges_core::PermbindDrawers;
    use big_cartridges_core::PermbindUnstableDrawerSteward;
    use big_cartridges_core::RoutineUse;
    use method_core::Method;

    let methods = [
        (
            service::ListDrawers::XRPC,
            "List the drawers holding a deck",
        ),
        (service::PutDoc::XRPC, "Found a document for a new deck"),
        (doc::ReadDatums::XRPC, "Read a deck"),
        (doc::WriteDatums::XRPC, "Save a deck"),
    ];
    let mut access = NodeAccess {
        permbinds: [
            (
                "steward".to_owned(),
                Permbind::UnstableDrawerSteward(PermbindUnstableDrawerSteward {
                    description: "Every drawer this node holds, and the ones it joins later".into(),
                    extra: Default::default(),
                }),
            ),
            (
                "drawers".to_owned(),
                Permbind::Drawers(PermbindDrawers {
                    description: "Drawers holding a deck".into(),
                    resolution: Default::default(),
                    read: Some(Necessity::Optional),
                    write: Some(Necessity::Optional),
                    create: None,
                    delete: None,
                    extra: Default::default(),
                }),
            ),
            (
                "decks".to_owned(),
                Permbind::Datum(PermbindDatum {
                    nsid: Nsid::literal(micro_lab_manifest::NOTE),
                    description: "Decks, kept as note documents".into(),
                    read: Some(Necessity::Optional),
                    write: Some(Necessity::Optional),
                    create: Some(Necessity::Optional),
                    delete: None,
                    extra: Default::default(),
                }),
            ),
        ]
        .into(),
        // The steward permbind declares no access of its own, so its use asks for none.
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
                "decks".to_owned(),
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
            Permbind::Method(big_cartridges_core::PermbindMethod {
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

    #[test]
    fn manifest_wire_shape_is_reviewable() {
        insta::assert_yaml_snapshot!(sidecar());
    }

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
