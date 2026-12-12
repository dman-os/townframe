use super::*;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::ListDatums;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use big_cartridges_core::protocol::InstallCartridge;
use big_ndk_testing::NodeCaller;
use big_ndk_testing::TestNode;
use intxt_core::client::Caller;
use intxt_core::client::Index;
use intxt_core::client::IntxtError;
use intxt_core::generic::Body;

mod allocation;
mod retries;

fn title() -> Title {
    Title {
        title: "Port the sync".into(),
        description: Some("Notes *in markdown*".into()),
        extra: Default::default(),
    }
}

async fn installed() -> TestNode {
    let node = big_ndk_testing::node().boot().await;
    let manifest = cartridge();
    let pin = node.big_node().core.publish_fixture(&manifest).await;
    node.caller()
        .call(InstallCartridge { cartridge: pin })
        .await
        .unwrap();
    node.enable(&manifest.id).await;
    node
}

async fn reader(caller: NodeCaller, drawer: &DrawerRef) -> Caller<NodeCaller> {
    let read = DrawerReach {
        access: DrawerAccess::Read,
        read: DatumKinds::Only(
            [Intxt::ID, Title::ID, Body::ID]
                .map(|id| big_cabinet_core::DatumTag::new(id).unwrap())
                .into(),
        ),
        write: DatumKinds::Only(Default::default()),
    };
    let handle = caller
        .call(MintDocCapability {
            capability: None,
            rights: Rights::USE,
            subject: None,
            scope: DocScope {
                drawers: [(DocId::new(drawer.drawer.node().0), read)].into(),
                ..Default::default()
            },
        })
        .await
        .unwrap();
    Caller::new(caller, handle.capability_id)
}

#[tokio::test]
async fn native_index_roundtrip() {
    let node = installed().await;
    let (root, index) = create_once(
        node.caller(),
        title(),
        CommandId::try_from("first".to_owned()).unwrap(),
    )
    .await
    .unwrap();
    let other = node
        .caller()
        .call(CreateDrawer {
            capability: None,
            accepts: None,
        })
        .await
        .unwrap();
    let plain = node
        .caller()
        .call(ListDrawers { capability: None })
        .await
        .unwrap();
    let empty = plain
        .drawers
        .iter()
        .find(|view| view.drawer == other)
        .unwrap();
    assert_eq!(
        reader(node.caller(), &other)
            .await
            .open(empty)
            .await
            .unwrap(),
        None
    );
    let shared = put(
        &Client::new(Xrpc(node.caller())),
        &other,
        Some(index.clone()),
    )
    .await
    .unwrap();
    assert!(shared.listed);
    assert_eq!(shared.kind, EntryKind::Shared);

    let fresh = node.caller();
    let listed = fresh.call(ListDrawers { capability: None }).await.unwrap();
    let view = |drawer: &DrawerRef| listed.drawers.iter().find(|v| &v.drawer == drawer).unwrap();
    let owned = &view(&root).docs;
    assert_eq!(owned.len(), 1);
    assert_eq!(owned[0].doc, index);
    assert_eq!(owned[0].kind, EntryKind::Owned);
    assert_eq!(owned[0].state, EntryState::Listed);
    let client = reader(fresh.clone(), &root).await;
    assert_eq!(
        client.open(view(&root)).await.unwrap(),
        Some((
            index,
            Index {
                title: title(),
                body: Body::default()
            }
        ))
    );
    assert!(matches!(
        client.open(view(&other)).await,
        Err(IntxtError::Cabinet(ClientError::Method(DocsError::Denied)))
    ));
    assert_eq!(
        reader(fresh.clone(), &other)
            .await
            .open(view(&other))
            .await
            .unwrap(),
        None
    );

    // Inspect every key, not a projection restricted to the three expected records.
    let handle = fresh
        .call(MintDocCapability {
            capability: None,
            rights: Rights::USE,
            subject: None,
            scope: DocScope {
                read: DocScope::read_all([root.descriptor.clone()]),
                ..Default::default()
            },
        })
        .await
        .unwrap();
    let descriptor = fresh
        .call(ListDatums {
            capability: handle.capability_id,
            doc_id: root.descriptor,
            at: At::Current,
            with_authors: false,
        })
        .await
        .unwrap();
    assert!(!descriptor.datums.is_empty());
    assert!(
        descriptor
            .datums
            .keys()
            .all(|key| !key.tag().as_str().starts_with("org.example.intxt"))
    );
    node.stop().await;
}
