//! A node boots on the hive with its blob workers, and they follow the drawers the node's
//! individual stands in.

use big_cabinet_core::drawer::node::DocKind;

use super::*;

/// Stops a node the way the e2e suites do not need the component-by-component checks for.
async fn stop_node(node: BigNode, stop: StopToken) {
    drop(node);
    stop.stop().await.unwrap();
}

/// A booted node and a handle on its database.
async fn boot(runtime: &Arc<SqliteRuntime>) -> (BigNode, StopToken, Database) {
    utils_rs::testing::setup_tracing_once();
    let sql = runtime.ephemeral(&[]).unwrap();
    let cfg = config(secrets().await, sql.clone());
    let (node, stop) = BigNode::boot(cfg).await.unwrap();
    (node, stop, sql)
}

/// Model a client restarting the whole request on either lost allocation reply. Nothing
/// but the two command ids and the input datums is supplied by the client on retry.
#[tokio::test(flavor = "multi_thread")]
async fn allocation_reopens_one_owned_document_after_both_replies_are_lost() {
    use big_cabinet_core::doc::DocsError;
    use big_cabinet_core::drawer::service::CreateDrawer;
    use big_cabinet_core::drawer::service::DrawersError;
    use big_cabinet_core::drawer::service::ListDrawers;
    use big_cabinet_core::drawer::views::EntryKind;
    use big_cabinet_core::drawer::views::EntryState;
    use big_cabinet_core::drawer::views::ListedDoc;
    use service_utils_rs::ClientError;

    let mut cluster = harness::Cluster::boot(&["author"]).await;
    let drawer_command = CommandId::try_from("root.createDrawer".to_owned()).unwrap();
    let doc_command = CommandId::try_from("root.createDoc".to_owned()).unwrap();
    let drawer = async |node: &BigNode, command| {
        node.core
            .drawers
            .client
            .call_with(
                RequestContext::root(),
                operator(node).metadata(),
                CreateDrawer {
                    command,
                    capability: None,
                    accepts: None,
                },
            )
            .await
    };
    let list = async |node: &BigNode| {
        node.core
            .drawers
            .client
            .call_with(
                RequestContext::root(),
                operator(node).metadata(),
                ListDrawers { capability: None },
            )
            .await
            .unwrap()
            .drawers
    };
    let before = list(cluster.node(0)).await.len();
    let first = drawer(cluster.node(0), drawer_command.clone())
        .await
        .unwrap();
    cluster.stop(0).await;
    cluster.restart(0).await;
    let mut receipt = None;
    for _ in 0..2 {
        let node = cluster.node(0);
        let reopened = drawer(node, drawer_command.clone()).await.unwrap();
        assert_eq!(reopened, first);
        let placement = format!("owned {}", reopened.drawer);
        let handle = capability(
            node,
            DocScope {
                create: BTreeSet::from([placement.clone()]),
                ..DocScope::default()
            },
        )
        .await;
        let doc = async |command| {
            node.core
                .docs
                .client
                .call(
                    RequestContext::root(),
                    CreateDoc {
                        capability: handle,
                        command,
                        placement: placement.clone(),
                        datums: BTreeMap::from([(
                            key(),
                            json!({"$type": NOTE, "value": "marker"}),
                        )]),
                    },
                )
                .await
        };
        assert!(matches!(
            doc(drawer_command.clone()).await,
            Err(ClientError::Method(DocsError::CommandReused { .. }))
        ));
        let current = doc(doc_command.clone()).await.unwrap();
        assert!(matches!(
            drawer(node, doc_command.clone()).await,
            Err(ClientError::Method(DrawersError::CommandReused { .. }))
        ));
        if let Some(original) = &receipt {
            assert_eq!(original, &current);
        }
        let views = list(node).await;
        assert_eq!(views.len(), before + 1);
        let view = views
            .iter()
            .find(|view| view.drawer == first.drawer)
            .unwrap();
        assert_eq!(
            view.docs,
            [ListedDoc {
                doc: current.doc_id.clone(),
                kind: EntryKind::Owned,
                state: EntryState::Listed,
            }]
        );
        receipt = Some(current);
        cluster.stop(0).await;
        cluster.restart(0).await;
    }
    let receipt = receipt.unwrap();
    cluster.note_is(0, &receipt.doc_id, "main", "marker").await;
    cluster.stop_all().await;
}

/// The names the blob workers mirror for `drawer`, from the node's own database.
async fn mirrored_inventories(sql: &Database, drawer: &DocId) -> Vec<String> {
    big_blobs::workers::mirrored_inventories(sql, drawer)
        .await
        .unwrap()
        .unwrap_or_default()
        .into_keys()
        .collect()
}

/// The first boot on the hive: the workers start over the default drawer, which is founded with its
/// main inventory, and the node stops again.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_boots_its_blob_workers_over_its_default_drawer() {
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (node, stop, sql) = boot(&runtime).await;
    let default = node.core.drawers.node_default_drawer().await.unwrap();
    let drawer = DocId::new(default.drawer.node().0);
    assert_eq!(mirrored_inventories(&sql, &drawer).await, ["main"]);
    stop_node(node, stop).await;
}

/// A drawer founded after boot, and an inventory added to it, reach the workers through the
/// listing: no drawer is named to them up front.
#[tokio::test(flavor = "multi_thread")]
async fn the_blob_workers_follow_drawers_and_inventories_that_appear_after_boot() {
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (node, stop, sql) = boot(&runtime).await;
    let reference = node
        .core
        .drawers
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let drawer = DocId::new(reference.drawer.node().0);
    while mirrored_inventories(&sql, &drawer).await != ["main"] {
        tokio::task::yield_now().await;
    }
    node.core
        .drawers
        .drawers
        .get(reference)
        .await
        .unwrap()
        .add_inventory("backup")
        .await
        .unwrap();
    while mirrored_inventories(&sql, &drawer).await != ["backup", "main"] {
        tokio::task::yield_now().await;
    }
    stop_node(node, stop).await;
}

/// A poll that follows a drawer (`InDrawer`) hears of a document joining it as a fact of the
/// listing: the document's datums are not written again when another drawer's document is supplied
/// into this one, so only the listing's move can bring it into the poll. A document of a drawer the
/// poll does not follow is never delivered.
#[tokio::test(flavor = "multi_thread")]
async fn a_poll_that_follows_a_drawer_hears_of_a_document_that_is_supplied_into_it() {
    use std::collections::BTreeMap;

    use big_cabinet_core::DatumKey;
    use big_cabinet_core::authority::Authorization;
    use big_cabinet_core::authority::Rights;
    use big_cabinet_core::doc::CommandId;
    use big_cabinet_core::doc::CreateDoc;
    use big_cabinet_core::doc::DatumEvent;
    use big_cabinet_core::doc::DocScope;
    use big_cabinet_core::doc::DrawerReach;
    use big_cabinet_core::doc::MintDocCapability;
    use big_cabinet_core::doc::PollDatums;
    use big_cabinet_core::drawer::DrawerAccess;
    use big_cabinet_core::drawer::views::AddDoc;
    use big_cabinet_core::drawer::views::MemberLevel;
    use big_cabinet_core::query::DatumSelection;
    use big_cabinet_core::query::Predicate;

    const NOTE: &str = "org.example.note";
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (node, stop, _sql) = boot(&runtime).await;
    let followed = node.core.drawers.node_default_drawer().await.unwrap();
    let other = node
        .core
        .drawers
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let (followed_id, other_id) = (
        DocId::new(followed.drawer.node().0),
        DocId::new(other.drawer.node().0),
    );
    // The two realms have distinct devices. Give the followed drawer's device Read in
    // the source drawer, not a listing in the followed drawer: the poll must stay quiet.
    let drawers = &node.core.drawers.drawers;
    let device = drawers.realm(followed.drawer).await.unwrap().device;
    drawers
        .get(other)
        .await
        .unwrap()
        .add_member(device.into(), MemberLevel::Read)
        .await
        .unwrap();
    let placement = format!("drawer {other_id}");
    let capability = |scope: DocScope| {
        let node = &node;
        async move {
            node.core
                .docs
                .client
                .call_with(
                    RequestContext::root(),
                    Authorization::identity(node.core.drawers_actor.capability).metadata(),
                    MintDocCapability {
                        capability: None,
                        scope,
                        rights: Rights::USE,
                        subject: None,
                    },
                )
                .await
                .unwrap()
                .capability_id
        }
    };
    let writer = capability(DocScope {
        create: BTreeSet::from([placement.clone()]),
        ..DocScope::default()
    })
    .await;
    let follower = capability(DocScope {
        drawers: BTreeMap::from([(
            followed_id.clone(),
            DrawerReach::all_kinds(DrawerAccess::Read),
        )]),
        ..DocScope::default()
    })
    .await;
    let key: DatumKey = format!("{NOTE}/main").parse().unwrap();
    let tag = key.tag().clone();
    let poll = |after: u64, hold_ms: u32| PollDatums {
        capability: follower,
        predicate: Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: followed_id.clone(),
                    transitive: false,
                    at_least: DrawerAccess::Read,
                },
                Predicate::HasTag { tag: tag.clone() },
            ],
        },
        datums: DatumSelection::Of {
            tags: BTreeSet::from([tag.clone()]),
            keys: BTreeSet::new(),
        },
        after,
        limit: 0,
        hold_ms,
    };
    let docs = &node.core.docs.client;
    let replay = docs.call(RequestContext::root(), poll(0, 0)).await.unwrap();
    assert!(replay.caught_up);
    let created = docs
        .call(
            RequestContext::root(),
            CreateDoc {
                capability: writer,
                command: CommandId::try_from("note".to_owned()).unwrap(),
                placement,
                datums: BTreeMap::from([(
                    key.clone(),
                    serde_json::json!({"$type": NOTE, "value": "elsewhere"}),
                )]),
            },
        )
        .await
        .unwrap();
    // The note is in the other drawer: wait until the index holds it, so the quiet answer below is
    // the poll's and not an index that has not caught up.
    let reader = capability(DocScope {
        read: DocScope::read_all([created.doc_id.clone()]),
        ..DocScope::default()
    })
    .await;
    let mut through = replay.through;
    while docs
        .call(
            RequestContext::root(),
            PollDatums {
                capability: reader,
                predicate: Predicate::IsDoc {
                    doc_id: created.doc_id.clone(),
                },
                datums: DatumSelection::All,
                after: 0,
                limit: 0,
                hold_ms: 0,
            },
        )
        .await
        .unwrap()
        .events
        .is_empty()
    {
        tokio::task::yield_now().await;
    }
    let quiet = docs
        .call(RequestContext::root(), poll(through, 0))
        .await
        .unwrap();
    through = quiet.through;
    assert!(quiet.events.is_empty(), "{:?}", quiet.events);

    drawers
        .add_doc(AddDoc {
            drawer: followed.drawer,
            doc: created.doc_id.clone(),
        })
        .await
        .unwrap();
    let joined = loop {
        let page = docs
            .call(RequestContext::root(), poll(through, 5_000))
            .await
            .unwrap();
        through = page.through;
        if !page.events.is_empty() {
            break page.events;
        }
    };
    assert!(
        joined.iter().all(|event| matches!(
            event,
            DatumEvent::Datum { doc_id, datum_key, .. }
                if *doc_id == created.doc_id && *datum_key == key
        )),
        "{joined:?}"
    );
    assert!(!joined.is_empty());
    stop_node(node, stop).await;
}
