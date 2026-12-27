//! The blob workers retain a nodule's handler artifact through the `Blob` datum the nodule
//! service keeps in the config document, and release it when the nodule is uninstalled.

use std::time::Duration;

use big_blobs_core::Blob;
use big_blobs_core::BlobId;
use big_blobs_core::CipherBlob;
use big_blobs_core::Jwk;
use big_cabinet_core::datum::DatumMember;
use big_cartridges_core::Cartridge;
use big_cartridges_core::ComponentExport;
use big_cartridges_core::Nodule;
use big_cartridges_core::Routine;
use big_cartridges_core::RoutineImpl;
use big_cartridges_core::example_cartridge;
use big_cartridges_core::protocol::UninstallCartridge;
use big_cartridges_core::test_support::FixtureCartridge;
use big_nodule_core::config::artifact_key;
use method_core::ByteBody;

use super::all_datums;
use super::put_cap;
use crate::tests::*;

const CARTRIDGE: &str = example_cartridge!("artifacts");

async fn retained(sql: &Database, document: &DocId) -> BTreeSet<String> {
    sql.query(
        "SELECT digest FROM big_blobs_retention WHERE doc_id = ?1",
        (document.to_string(),),
    )
    .await
    .unwrap()
    .all::<(String,)>()
    .unwrap()
    .into_iter()
    .map(|(digest,)| digest)
    .collect()
}

#[tokio::test]
async fn the_blob_workers_retain_a_nodules_handler_artifact_through_the_config_document() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.ephemeral(&[]).unwrap();
    let (node, stop) = BigNode::boot(config(Arc::clone(&secrets), sql.clone()))
        .await
        .unwrap();
    let config_doc: DocId = sqlite_rs::Sql::new("SELECT doc_id FROM nodule_config_doc")
        .query(&sql)
        .await
        .unwrap()
        .one::<(String,)>()
        .unwrap()
        .0
        .parse()
        .unwrap();

    let bytes = b"handler component bytes";
    let info = node
        .core
        .blobs
        .put(
            RequestContext::root(),
            put_cap(&node).await,
            ByteBody::from_bytes(bytes.to_vec()),
        )
        .await
        .unwrap();
    let mut nodule = Nodule::default();
    nodule.routines.insert(
        "org.example.other.ping".into(),
        Routine {
            r#impl: RoutineImpl::ComponentExport(ComponentExport {
                component: "handler".into(),
                export: "handle".into(),
                extra: Default::default(),
            }),
            implements: "org.example.other.ping".parse().unwrap(),
            uses: Default::default(),
            extra: Default::default(),
        },
    );
    let mut cartridge = FixtureCartridge::new(Cartridge::new(
        CARTRIDGE.parse().unwrap(),
        "1.0.0".parse().unwrap(),
    ));
    cartridge.nodule = Some(nodule);
    cartridge.with_wasm("handler", bytes);

    let operator = Authorization::identity(node.core.authority.root);
    crate::tests::nodule_wasm::admit(&node, cartridge).await;

    // The config document also carries the core cartridge's own handler artifact, which the
    // workers retain on their own schedule (no ordering against this test), so the test follows
    // its own artifact: the workers pick the config document up, encrypt the referenced bytes
    // into it, and retain both representations for it.
    let slot = artifact_key(&CARTRIDGE.parse().unwrap(), "handler");
    let representation_key = |tag: &str| DatumKey::new(tag, slot.slot_bytes().to_vec()).unwrap();
    let (datums, cipher) = loop {
        let datums = all_datums(&node, &config_doc).await.datums;
        if let Some(DatumRead::Accepted { value, .. }) =
            datums.get(&representation_key(CipherBlob::ID))
        {
            let cipher: CipherBlob = serde_json::from_value(value.clone()).unwrap();
            break (datums, cipher);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let DatumRead::Accepted { value, .. } = &datums[&slot] else {
        panic!("the artifact reference is accepted: {:?}", datums[&slot]);
    };
    assert_eq!(
        serde_json::from_value::<Blob>(value.clone())
            .unwrap()
            .digest,
        info.blob_id.to_string()
    );
    assert!(matches!(
        &datums[&representation_key(Jwk::ID)],
        DatumRead::Accepted { .. }
    ));
    // The retention table spells ids in the multihash form, the datums in the bare one.
    let ours = BTreeSet::from([cipher.representation.digest.parse().unwrap(), info.blob_id]);
    let ours_retained = async || {
        retained(&sql, &config_doc)
            .await
            .iter()
            .map(|digest| digest.parse::<BlobId>().unwrap())
            .filter(|digest| ours.contains(digest))
            .collect::<BTreeSet<_>>()
    };
    while ours_retained().await != ours {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Uninstalling removes the reference, and with it the document's retention.
    node.core
        .nodules
        .client
        .call_with(
            RequestContext::root(),
            operator.metadata(),
            UninstallCartridge {
                cartridge_id: CARTRIDGE.parse().unwrap(),
            },
        )
        .await
        .unwrap();
    while !ours_retained().await.is_empty() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shutdown(node, stop).await;
}
