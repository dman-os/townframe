use std::sync::atomic::Ordering;

use super::*;

fn fixture_sidecar() -> clay_mdk::Sidecar {
    clay_mdk::Sidecar::new("fixture", 1, clay_mdk::ManifestBuilder::new().build())
}
#[tokio::test]
async fn system_back_is_claimed_only_while_the_shell_can_go_back() {
    let back = SystemBack {
        requested: tokio::sync::Notify::const_new(),
        can_back: std::sync::atomic::AtomicBool::new(false),
    };
    assert!(
        !back.request(),
        "the shell on its home leaves back to the system"
    );
    back.can_back.store(true, Ordering::Release);
    assert!(back.request());
    // The permit is stored, so a request made before the shell's task waits is not lost.
    back.requested.notified().await;
}

/// A package named in [`daytxt_core::enabled_on_admission`] is admitted enabled; any other discovered
/// package is admitted disabled.
#[tokio::test]
async fn the_theme_lab_is_admitted_enabled_and_other_packages_are_not() {
    let package = |origin: &str, sidecar: &clay_mdk::Sidecar| PackageFiles {
        origin: origin.to_owned(),
        manifest_json: serde_json::to_vec(sidecar).unwrap(),
        component: Vec::new(),
    };
    let theme_lab = package("theme-lab", &micro_theme_lab_manifest::sidecar());
    // Diagnostics do not authenticate a package, even if a path looks like a catalog origin.
    let fixture = package(
        "cartridge did:example:publisher/fixture",
        &fixture_sidecar(),
    );
    let theme_lab_id = clay_mdk::MicroId::local(micro_theme_lab_manifest::ID);
    let fixture_id = clay_mdk::MicroId::local("fixture");
    let runtime = native_runtime(
        Arc::new(clay_store::MemoryStore::default()),
        Vec::new(),
        vec![theme_lab, fixture],
        &[],
        Vec::new(),
        wasmtime_engine(standalone_wasmtime()),
        &|_| panic!("a bundled package must not look up node credentials"),
    )
    .await
    .unwrap();
    assert!(
        runtime.installation_errors.is_empty(),
        "{:?}",
        runtime.installation_errors
    );
    assert!(runtime.is_enabled(&theme_lab_id));
    assert!(!runtime.is_enabled(&fixture_id));
}

/// A cartridge replaces a bundle by name, but not another publisher's cartridge. Each
/// factory receives its own component and the node is asked for egress by its full id.
#[tokio::test]
async fn cartridge_packages_keep_their_publishers_for_node_access() {
    let manifest_json = serde_json::to_vec(&fixture_sidecar()).unwrap();
    let bundled = PackageFiles {
        origin: "fixture".to_owned(),
        manifest_json: manifest_json.clone(),
        component: vec![],
    };
    let id = "did:example:publisher/fixture";
    let other_id = "did:example:other/fixture";
    let cartridge = |id: &str, component: &[u8]| clay_node::CartridgeMicro {
        micro: id.to_owned(),
        manifest_json: manifest_json.clone(),
        component: component.to_vec(),
    };
    let egress_ids = std::cell::RefCell::new(Vec::new());
    let engine = wasmtime_engine(standalone_wasmtime());
    let runtime = native_runtime(
        Arc::new(clay_store::MemoryStore::default()),
        Vec::new(),
        vec![bundled],
        &[cartridge(id, b"first"), cartridge(other_id, b"second")],
        Vec::new(),
        move |resources, micro: clay_mdk::MicroId, manifest, bindings, egress, bytes: Vec<u8>| {
            match micro.as_str() {
                published if published == id => assert_eq!(bytes, b"first"),
                published if published == other_id => assert_eq!(bytes, b"second"),
                other => panic!("unexpected package {other}"),
            }
            engine(resources, micro, manifest, bindings, egress, bytes)
        },
        &|micro| {
            egress_ids.borrow_mut().push(micro.to_owned());
            None
        },
    )
    .await
    .unwrap();
    assert!(runtime.installation_errors.is_empty());
    let mut egress_ids = egress_ids.into_inner();
    egress_ids.sort();
    assert_eq!(
        egress_ids,
        [other_id, id],
        "each lookup uses the full node identity"
    );
    assert!(runtime.micros().iter().any(|micro| micro.as_str() == id));
    assert!(
        runtime
            .micros()
            .iter()
            .any(|micro| micro.as_str() == other_id)
    );
    assert!(
        !runtime
            .micros()
            .contains(&clay_mdk::MicroId::local("fixture"))
    );
}

/// The shell's query and both of its presentations, written together into one document on the
/// node this host boots, come back accepted and unchanged, and each presentation leads to the
/// query stored beside it.
#[tokio::test]
async fn the_node_stores_the_shells_query_and_presentations() {
    use big_cabinet_core::DatumKey;
    use big_cabinet_core::DatumTag;
    use big_cabinet_core::DocId;
    use big_cabinet_core::authority::Rights;
    use big_cabinet_core::datum::DatumMember;
    use big_cabinet_core::dmeta::Uuid7;
    use big_cabinet_core::doc::At;
    use big_cabinet_core::doc::CommandId;
    use big_cabinet_core::doc::CreateDoc;
    use big_cabinet_core::doc::DatumKinds;
    use big_cabinet_core::doc::DatumRead;
    use big_cabinet_core::doc::DocScope;
    use big_cabinet_core::doc::MintDocCapability;
    use big_cabinet_core::doc::ReadDatums;
    use big_cabinet_core::doc::WriteDatums;
    use big_cabinet_core::doc::WriteMode;
    use big_cabinet_core::drawer::service::CreateDrawer;
    use daytxt_views::Presentation;
    use daytxt_views::Query;

    let root = tempfile::tempdir().unwrap();
    let node = clay_node::NodeComposition::boot(clay_node::NodeConfig {
        root: root.path().to_owned(),
        bootstrap: Vec::new(),
        schemas: shell_schemas(),
        installs: Vec::new(),
        serve: false,
    })
    .await
    .unwrap();
    let operator = node.operator();
    let created = operator
        .call(CreateDrawer {
            capability: None,
            command: CommandId::try_from(format!("native-drawer-{}", Uuid7::new())).unwrap(),
            accepts: None,
        })
        .await
        .unwrap();
    let placement = format!("owned {}", DocId::new(created.drawer.node().0));
    let create_cap = operator
        .call(MintDocCapability {
            capability: None,
            subject: None,
            rights: Rights::USE,
            scope: DocScope {
                create: [placement.clone()].into(),
                ..DocScope::default()
            },
        })
        .await
        .unwrap();
    let doc_id = operator
        .call(CreateDoc {
            capability: create_cap.capability_id,
            command: CommandId::try_from(format!("native-doc-{}", Uuid7::new())).unwrap(),
            placement,
            datums: Default::default(),
        })
        .await
        .unwrap()
        .doc_id;

    let key = |text: &str| text.parse::<DatumKey>().unwrap();
    let stored: std::collections::BTreeMap<DatumKey, serde_json::Value> = [
        (key(Query::NOTES), serde_json::to_value(Query::notes())),
        (
            key(Presentation::LIST),
            serde_json::to_value(Presentation::list()),
        ),
        (
            key(Presentation::TILES),
            serde_json::to_value(Presentation::tiles()),
        ),
    ]
    .map(|(key, value)| (key, value.unwrap()))
    .into();
    let kinds = DatumKinds::Only(
        [Query::ID, Presentation::ID]
            .map(|id| DatumTag::new(id).unwrap())
            .into(),
    );
    let docs = operator
        .call(MintDocCapability {
            capability: None,
            subject: None,
            rights: Rights::USE,
            scope: DocScope {
                read: [(doc_id.clone(), kinds.clone())].into(),
                write: [(doc_id.clone(), kinds)].into(),
                ..DocScope::default()
            },
        })
        .await
        .unwrap();
    operator
        .call(WriteDatums {
            capability: docs.capability_id,
            command: None,
            drawer: created.drawer,
            doc_id: doc_id.clone(),
            mode: WriteMode::AtCurrent,
            set: stored.clone(),
            remove: Default::default(),
        })
        .await
        .unwrap();
    let read = operator
        .call(ReadDatums {
            capability: docs.capability_id,
            doc_id: doc_id.clone(),
            at: At::Current,
            datums: Some(stored.keys().cloned().collect()),
            optimistic: false,
        })
        .await
        .unwrap();
    let accepted: std::collections::BTreeMap<_, _> = read
        .datums
        .into_iter()
        .map(|(key, read)| match read {
            DatumRead::Accepted { value, .. } => (key, value),
            other => panic!("{key} is not accepted: {other:?}"),
        })
        .collect();
    assert_eq!(accepted, stored);

    for at in [Presentation::LIST, Presentation::TILES] {
        let view: Presentation = serde_json::from_value(accepted[&key(at)].clone()).unwrap();
        let query = view.resolve(&doc_id).unwrap().query;
        assert_eq!(query.document().resolve(&doc_id), doc_id, "{at}");
        let query: Query = serde_json::from_value(accepted[query.key()].clone()).unwrap();
        query.lower(created.drawer).unwrap();
    }
    node.stop().await.unwrap();
}
