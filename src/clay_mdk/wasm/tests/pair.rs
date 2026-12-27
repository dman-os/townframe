use std::sync::Arc;

use clay_host::CollectionContract;

use super::*;
use crate::CollectionDecl;
use crate::DeclaredCollection;
use crate::Sidecar;
use crate::native::BoundCollection;
use crate::native::ValueSchemas;
use crate::native::declared_rows;
use crate::native::manifest_scope;

#[tokio::test]
async fn view_props_pair_wasmtime() {
    in_local_set(pair(false)).await;
}

#[cfg(feature = "wcmp")]
#[tokio::test]
async fn view_props_pair_wcmp() {
    in_local_set(pair(true)).await;
}

async fn pair(wcmp: bool) {
    use crate::props_manifest::Cards;
    use crate::props_manifest::provider;
    use crate::props_manifest::supplier;
    let host = Host::new();
    let components = NativeComponents::new(&host);
    let supplier = supplier();
    let cards = provider();
    let supplier_id = clay_host::MicroId::from(&MicroId::local("dayframe.supplier"));
    let cards_id = clay_host::MicroId::from(&MicroId::local("dayframe.cards"));
    let mut schemas = ValueSchemas::default();
    schemas.admit(&supplier.schemas).unwrap();
    schemas.admit(&cards.schemas).unwrap();
    let resources = Resources::new(
        components.clone(),
        DocumentService::new(16),
        CollectionRegistry::new(ReplicaId::from_bytes([1; ReplicaId::LEN])),
        Arc::new(schemas),
        [(supplier_id.clone(), &supplier), (cards_id.clone(), &cards)],
    );
    let collection = resources
        .collections
        .declare(
            CollectionContract {
                id: LexRef::literal(Cards::NSID),
                key_schema: LexRef::literal(Cards::KEY_SCHEMA),
                value_schema: LexRef::literal(Cards::VALUE_SCHEMA),
            },
            clay_guest_session::collections::durable_bytes_registrations(
                Arc::new(clay_store::MemoryStore::new()),
                Cards::NSID.as_bytes().to_vec(),
                std::num::NonZeroUsize::new(64).unwrap(),
                [0, 0],
            )
            .await
            .unwrap(),
        )
        .unwrap();
    let mut rows = declared_rows(
        &MicroId::local("dayframe.cards"),
        &Sidecar::new("dayframe.cards", 1, cards.clone()),
    )
    .unwrap();
    resources
        .collections
        .collection(&collection)
        .unwrap()
        .install(
            &manifest_scope(&cards_id),
            clay_collection::Retention::Installation,
            resources.collections.writer(&cards_id),
            rows.remove("cards").unwrap(),
        )
        .await
        .unwrap()
        .dispatch();
    let mut micros = Vec::new();
    for (identity, name, component, manifest, binding) in [
        (
            cards_id.clone(),
            "dayframe.cards",
            "props_provider",
            cards,
            BoundCollection::write(collection.clone()),
        ),
        (
            supplier_id.clone(),
            "dayframe.supplier",
            "props_supplier",
            supplier,
            BoundCollection::read(collection),
        ),
    ] {
        let bindings = CollectionBindings::new([("cards".into(), binding)]);
        let micro = MicroId::local(name);
        let factory = if wcmp {
            #[cfg(feature = "wcmp")]
            {
                let engine = clay_rt_wcmp_wasmi::engine().unwrap();
                let variable = format!("DAYTXT_{}_COMPONENT", component.to_uppercase());
                let bytes = Rc::new(std::fs::read(std::env::var(variable).unwrap()).unwrap());
                crate::wcmp::factory(
                    resources.clone(),
                    micro,
                    manifest,
                    bindings,
                    None,
                    move || {
                        let bytes = Rc::clone(&bytes);
                        let engine = engine.clone();
                        async move { clay_rt_wcmp::WcmpPackage::load(engine, &bytes).await }
                    },
                )
            }
            #[cfg(not(feature = "wcmp"))]
            unreachable!()
        } else {
            let package = component_package(component).await.unwrap();
            factory(
                resources.clone(),
                micro,
                manifest,
                bindings,
                None,
                move || std::future::ready(Ok(package.clone())),
            )
        };
        micros.push(ConfiguredMicro {
            identity,
            eager: false,
            enabled: true,
            requirements: BTreeMap::new(),
            unresolved_bindings: Vec::new(),
            factory,
        });
    }
    let supervisor = Rc::new(Supervisor::new(host.clone(), micros));
    let serving = tokio::task::spawn_local({
        let supervisor = Rc::clone(&supervisor);
        async move { supervisor.drive().await }
    });
    let slot = supervisor.acquire(&supplier_id, "view").await.unwrap();
    let mut dom = VirtualDom::new_with_props(
        mount_host_app,
        MountProps {
            components,
            owner: host.start("viewer"),
            reference: slot.component().unwrap(),
        },
    );
    let mut tree = SurfaceTree::new();
    dom.rebuild(&mut tree);
    async fn shows(dom: &mut VirtualDom, tree: &mut SurfaceTree, text: &str) {
        loop {
            dom.render_immediate(tree);
            if tree.text_content().contains(text) {
                return;
            }
            dom.wait_for_work().await;
        }
    }
    shows(&mut dom, &mut tree, "Show cards").await;
    assert!(tree.text_content().contains("Discovered: Card"));
    assert_eq!(supervisor.state(&cards_id), MicroState::Idle);
    click(&mut dom, &mut tree);
    shows(&mut dom, &mut tree, "Alpha: 0").await;
    shows(&mut dom, &mut tree, "Beta: 0").await;
    // The first card's Select is the first mounted button. The other card changes
    // only when its supplier handles this delegated request.
    click(&mut dom, &mut tree);
    shows(&mut dom, &mut tree, "Selected A: 0").await;
    assert!(tree.text_content().contains("A renders: 1"));
    assert!(tree.text_content().contains("B renders: 2"));
    supervisor.disable(&cards_id).await.unwrap();
    shows(&mut dom, &mut tree, "Section unavailable").await;
    click(&mut dom, &mut tree);
    shows(&mut dom, &mut tree, "Requested: Updated").await;
    supervisor.enable(&cards_id);
    shows(&mut dom, &mut tree, "Updated: 0").await;
    shows(&mut dom, &mut tree, "Selected A: 0").await;
    drop(dom);
    drop(slot);
    serving.abort();
    supervisor.shutdown().await.unwrap();
    host.close();
}
