//! A node boots on the hive with its blob workers, and they follow the drawers the node's
//! individual stands in.

use super::*;
use big_cabinet_core::drawer::node::DocKind;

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

/// The names the blob workers mirror for `drawer`, from the node's own database.
async fn mirrored_inventories(sql: &Database, drawer: &DocId) -> Vec<String> {
    sql.query(
            "SELECT name FROM big_blobs_drawer_inventories WHERE drawer_id = ? ORDER BY name",
            (drawer.to_string(),),
        )
        .await
        .unwrap()
        .all::<String>()
        .unwrap()
}

/// The first boot on the hive: the workers start over the default drawer, which is founded with its
/// main inventory, and the node stops again.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_boots_its_blob_workers_over_its_default_drawer() {
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (node, stop, sql) = boot(&runtime).await;
    let default = node.drawers.node_default_drawer().await.unwrap();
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
    let by = node.acting.for_node();
    let reference = node
        .drawers
        .drawers
        .create(by, DocKind::everything(), false)
        .await
        .unwrap();
    let drawer = DocId::new(reference.drawer.node().0);
    while mirrored_inventories(&sql, &drawer).await != ["main"] {
        tokio::task::yield_now().await;
    }
    node.drawers
        .drawers
        .get(by, reference)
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
