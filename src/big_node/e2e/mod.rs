use super::*;
use big_cabinet::SchemaRegistration;
use big_cabinet::SchemaRegistrationGroup;
use big_cabinet_core::DocId;
use serde_json::json;

mod boot;
mod peers;

const NOTE: &str = "org.example.note";

fn schemas() -> Arc<SchemaRepo> {
    Arc::new(
        SchemaRepo::open([SchemaRegistrationGroup::new(
            None,
            [SchemaRegistration::new(
                NOTE,
                json!({
                    "lexicon": 1,
                    "id": NOTE,
                    "defs": {"main": {"type": "record", "key": "tid", "record": {
                        "type": "object",
                        "required": ["value"],
                        "properties": {"value": {"type": "string"}}
                    }}}
                }),
            )],
            Vec::new(),
        )])
        .unwrap(),
    )
}

async fn secrets() -> Arc<SecretStore> {
    let keyring = keyring_core::mock::Store::new().unwrap() as Arc<keyring_core::CredentialStore>;
    Arc::new(SecretStore::boot_with_store(keyring).await.unwrap())
}

fn config(secrets: Arc<SecretStore>, sql: Database) -> Config {
    Config {
        identity_seed: [47; 32],
        hive: Default::default(),
        sql,
        schemas: schemas(),
        secrets,
        index_concurrency: NonZeroUsize::new(2).unwrap(),
        blob_parts: SqliteRuntime::new(Default::default())
            .ephemeral(&[])
            .unwrap(),
        blob_storage: big_blobs::Storage::memory().unwrap(),
        listeners: Default::default(),
        peers: None,
        allow_slot_takeover: false,
        allow_host_loopback: false,
        upload_hold_grace: None,
    }
}


async fn shutdown(node: BigNode, stop: StopToken) {
    drop(node);
    stop.stop().await.unwrap();
}
