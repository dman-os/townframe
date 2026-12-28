use big_cabinet_core::doc::ListDatums;
use big_ndk_testing::NodeCaller;
use big_ndk_testing::TestNode;

use super::*;

mod record;
mod retries;
mod session;

fn title() -> Title {
    Title {
        title: "Port the sync".into(),
        description: Some("Notes *in markdown*".into()),
        extra: Default::default(),
    }
}

/// What a new intxt titled [`title`] reads as.
fn empty_index() -> Index {
    Index {
        title: title(),
        body: Body::default(),
    }
}

fn command(name: &str) -> CommandId {
    CommandId::try_from(name.to_owned()).unwrap()
}

/// A node with intxt's records installed the way the operator installs them.
async fn installed() -> TestNode {
    let node = big_ndk_testing::node().boot().await;
    Native::new(node.caller()).install().await.unwrap();
    node
}

/// The document that describes `drawer`, which no request or view names.
async fn descriptor_of(node: &TestNode, drawer: DrawerId) -> DocId {
    let drawers = &node.big_node().core.drawers.drawers;
    drawers.reference_of(drawer).await.unwrap().descriptor
}

/// A reader holding a handle on intxt's records in `drawer` alone.
async fn reader(caller: NodeCaller, drawer: DrawerId) -> Caller<NodeCaller> {
    let read = DrawerReach {
        access: DrawerAccess::Read,
        read: DatumKinds::Only(
            [Intxt::ID, Title::ID, Body::ID]
                .map(|id| DatumTag::new(id).unwrap())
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
                drawers: [(DocId::new(drawer.node().0), read)].into(),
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
    let native = Native::new(node.caller());
    let (root, index) = native.create(title(), command("first")).await.unwrap();
    let DrawerHandle { drawer: other } = node
        .caller()
        .call(CreateDrawer {
            command: command("other"),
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
        reader(node.caller(), other)
            .await
            .open(empty)
            .await
            .unwrap(),
        None
    );
    let shared = native.share(root, other, index.clone()).await.unwrap();
    assert_eq!(shared.kind, EntryKind::Shared);

    let fresh = node.caller();
    let listed = fresh.call(ListDrawers { capability: None }).await.unwrap();
    let view = |drawer: DrawerId| listed.drawers.iter().find(|v| v.drawer == drawer).unwrap();
    let owned = &view(root).docs;
    assert_eq!(owned.len(), 1);
    assert_eq!(owned[0].doc, index);
    assert_eq!(owned[0].kind, EntryKind::Owned);
    assert_eq!(
        owned[0].state,
        big_cabinet_core::drawer::views::EntryState::Listed
    );
    let client = reader(fresh.clone(), root).await;
    assert_eq!(
        client.open(view(root)).await.unwrap(),
        Some((index.clone(), empty_index()))
    );
    assert!(matches!(
        client.open(view(other)).await,
        Err(IntxtError::Cabinet(ClientError::Method(DocsError::Denied)))
    ));
    assert_eq!(
        reader(fresh.clone(), other)
            .await
            .open(view(other))
            .await
            .unwrap(),
        None
    );

    // A fresh operator finds the one intxt among the node's default drawer, the plain drawer and
    // the drawer the index was shared into, without being told an id.
    let found = Native::new(fresh.clone()).list().await.unwrap();
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].0.drawer, root);
    assert_eq!(found[0].1.as_ref().unwrap(), &(index, empty_index()));

    let descriptor_doc = descriptor_of(&node, root).await;
    // Inspect every key, not a projection restricted to the three expected records.
    let handle = fresh
        .call(MintDocCapability {
            capability: None,
            rights: Rights::USE,
            subject: None,
            scope: DocScope {
                read: DocScope::read_all([descriptor_doc.clone()]),
                ..Default::default()
            },
        })
        .await
        .unwrap();
    let descriptor = fresh
        .call(ListDatums {
            capability: handle.capability_id,
            doc_id: descriptor_doc,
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

/// The records reach Cabinet through the registry: without the install a create is refused before it
/// allocates, and installing twice changes nothing.
#[tokio::test]
async fn install_is_required_and_repeatable() {
    let node = big_ndk_testing::node().boot().await;
    let native = Native::new(node.caller());
    let drawers = async || {
        node.caller()
            .call(ListDrawers { capability: None })
            .await
            .unwrap()
            .drawers
            .len()
    };
    let before = drawers().await;
    let refused = native.create(title(), command("before")).await;
    assert!(matches!(refused, Err(Error::NotInstalled)), "{refused:?}");
    assert_eq!(
        drawers().await,
        before,
        "a refused create allocates nothing"
    );
    assert!(native.list().await.unwrap().is_empty());

    let id = native.install().await.unwrap();
    assert_eq!(native.install().await.unwrap(), id);
    let installs = node
        .caller()
        .call(ListCartridgeInstalls {})
        .await
        .unwrap()
        .installs;
    assert_eq!(
        installs
            .iter()
            .filter(|record| record.cartridge_id == id)
            .count(),
        1
    );
    native.create(title(), command("after")).await.unwrap();
    assert_eq!(native.list().await.unwrap().len(), 1);
    node.stop().await;
}

/// A build that brings more records publishes them as a new version, because a version label never
/// changes content in the registry. A node that installed an earlier build's records is not left on
/// them: create refuses until `install` runs, and `install` moves the node to this build's records
/// and leaves them enabled.
#[tokio::test]
async fn install_moves_a_node_from_an_earlier_builds_records() {
    use big_cabinet_core::datum::Declaration;
    use big_cabinet_core::datum::Universe;
    use intxt_core::work::GitRepo;

    let node = big_ndk_testing::node().boot().await;
    let native = Native::new(node.caller());
    // The first build's records: the index and no captured work.
    let earlier = Universe::collect([
        Declaration::of::<Intxt>().unwrap(),
        Declaration::of::<Title>().unwrap(),
        Declaration::of::<Body>().unwrap(),
    ]);
    let id = native.install_records(&earlier).await.unwrap();
    let installed = async || {
        node.caller()
            .call(ListCartridgeInstalls {})
            .await
            .unwrap()
            .installs
            .into_iter()
            .find(|record| record.cartridge_id == id)
            .unwrap()
            .install
    };
    let before = installed().await;
    let refused = native.create(title(), command("before")).await;
    assert!(matches!(refused, Err(Error::NotInstalled)), "{refused:?}");

    assert_eq!(native.install().await.unwrap(), id);
    let after = installed().await;
    assert_ne!(after.cartridge, before.cartridge, "the install is repinned");
    assert!(after.nodule.is_some_and(|nodule| nodule.enabled));
    // Installing this build again publishes nothing new.
    assert_eq!(native.install().await.unwrap(), id);
    assert_eq!(installed().await.cartridge, after.cartridge);

    // A record only this build brings is stored.
    let (root, index) = native.create(title(), command("after")).await.unwrap();
    let key = DatumKey::from_text(GitRepo::ID, "0193b").unwrap();
    let handle = node
        .caller()
        .call(MintDocCapability {
            capability: None,
            rights: Rights::USE,
            subject: None,
            scope: DocScope {
                write: [(index.clone(), DatumKinds::Only([key.tag().clone()].into()))].into(),
                ..DocScope::default()
            },
        })
        .await
        .unwrap();
    node.caller()
        .call(WriteDatums {
            capability: handle.capability_id,
            command: Some(command("repo")),
            drawer: root,
            doc_id: index,
            mode: WriteMode::AtCurrent,
            set: [(key, serde_json::json!({"roots": ["a1b2"], "remotes": []}))].into(),
            remove: Default::default(),
        })
        .await
        .unwrap();
    node.stop().await;
}
