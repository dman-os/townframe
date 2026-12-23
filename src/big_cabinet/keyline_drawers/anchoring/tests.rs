use super::*;
use crate::keyline_drawers::listing::sqlite;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerRef;
use sqlite_rs::SqliteRuntime;

fn request(byte: u8) -> RequestAnchoring {
    RequestAnchoring {
        allowance: [byte; 16],
        request: [8; 16],
        reference: DrawerRef {
            drawer: GroupKey([12; 32]).into(),
            descriptor: DocId::new([13; 32]),
        },
        introducer: [24; 32],
        expires_at_ms: 100,
        limits: Limits {
            bytes: 1024,
            objects: 8,
            concurrent: 2,
        },
    }
}
fn allowance(byte: u8) -> Allowance {
    Allowance {
        principal: [byte; 32],
        id: [byte; 16],
        capacity: request(byte).limits,
        slots: 1,
        expires_at_ms: 200,
        reservation_ms: 10,
        enabled: true,
    }
}

#[tokio::test]
async fn requester_records_the_exact_intent_before_transmission() {
    let runtime = SqliteRuntime::new(Default::default());
    let db = runtime.ephemeral(sqlite::MIGRATIONS).unwrap();
    let intent = Intent {
        host: [5; 32],
        contact: "dial target".into(),
        request: request(1),
    };
    Store::new(db.clone()).remember(&intent).await.unwrap();
    let store = Store::new(db);
    store.remember(&intent).await.unwrap();
    let mut changed = intent.clone();
    changed.request.limits.bytes += 1;
    assert!(matches!(
        store.remember(&changed).await,
        Err(Error::Conflict)
    ));
    assert_eq!(store.intents().await.unwrap(), [intent]);
}

#[tokio::test]
async fn retry_and_capacity_survive_reopen() {
    let runtime = SqliteRuntime::new(Default::default());
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        Store::new(runtime.database(
            dir.path().join("node.sqlite"),
            sqlite::MIGRATIONS,
            sqlite::MIGRATION_TABLE,
        ))
    };
    let caller = [1; 32];
    let store = open();
    store.configure(allowance(1)).await.unwrap();
    let a = request(1);
    let b = RequestAnchoring {
        request: [9; 16],
        ..a.clone()
    };
    let (one, two) = tokio::join!(store.reserve(caller, &a, 10), store.reserve(caller, &b, 10));
    let (winner, loser) = match (one, two) {
        (Ok(row), Err(Error::Capacity)) => (row, b),
        (Err(Error::Capacity), Ok(row)) => (row, a),
        other => panic!("expected a single reservation: {other:?}"),
    };
    drop(store);
    let req = &winner.request;
    assert_eq!(open().reserve(caller, req, 11).await.unwrap(), winner);
    let changed = RequestAnchoring {
        expires_at_ms: 99,
        ..req.clone()
    };
    assert!(matches!(
        open().reserve(caller, &changed, 11).await,
        Err(Error::Conflict)
    ));
    let preparing = open().prepare(&winner, 12).await.unwrap();
    assert_eq!(
        open().status(caller, winner.id, 13).await.unwrap(),
        preparing
    );
    let active = open().activate(&preparing, 14).await.unwrap();
    assert_eq!(open().activate(&preparing, 15).await.unwrap(), active);
    assert_eq!(open().status(caller, winner.id, 20).await.unwrap(), active);
    assert!(matches!(
        open().withdraw(&winner, 20).await,
        Err(Error::Conflict)
    ));
    assert_eq!(
        open().live(20).await.unwrap(),
        std::slice::from_ref(&active)
    );
    assert!(matches!(
        open().reserve(caller, &loser, 21).await,
        Err(Error::Capacity)
    ));
    assert_eq!(
        open().reserve(caller, req, 100).await.unwrap().phase,
        Phase::Expired
    );
    assert!(matches!(
        open().activate(&preparing, 101).await,
        Err(Error::Conflict)
    ));
    let next = RequestAnchoring {
        expires_at_ms: 150,
        ..loser
    };
    let last = open().reserve(caller, &next, 101).await.unwrap();
    assert_ne!(winner.id, last.id);
    assert_eq!(
        open().reserve(caller, &next, 111).await.unwrap().phase,
        Phase::Expired
    );
    assert!(open().live(111).await.unwrap().is_empty());
}

#[tokio::test]
async fn revoking_spend_during_preparation_prevents_a_new_charge() {
    let runtime = SqliteRuntime::new(Default::default());
    let store = Store::new(runtime.ephemeral(sqlite::MIGRATIONS).unwrap());
    store.configure(allowance(1)).await.unwrap();
    let row = store.reserve([1; 32], &request(1), 1).await.unwrap();
    let preparing = store.prepare(&row, 2).await.unwrap();
    store
        .configure(Allowance {
            enabled: false,
            ..allowance(1)
        })
        .await
        .unwrap();
    assert!(matches!(
        store.activate(&preparing, 3).await,
        Err(Error::Denied)
    ));
    assert_eq!(store.live(4).await.unwrap(), [preparing]);
}

#[tokio::test]
async fn sponsors_share_a_realm_not_control_of_an_agreement() {
    let runtime = SqliteRuntime::new(Default::default());
    let store = Store::new(runtime.ephemeral(sqlite::MIGRATIONS).unwrap());
    let mut active = Vec::new();
    for byte in [1, 2] {
        store.configure(allowance(byte)).await.unwrap();
        let row = store.reserve([byte; 32], &request(byte), 1).await.unwrap();
        let row = store.prepare(&row, 2).await.unwrap();
        active.push(store.activate(&row, 3).await.unwrap());
    }
    assert_eq!(active[0].realm, active[1].realm);
    assert_ne!(active[0].id, active[1].id);
    assert!(matches!(
        store.status([2; 32], active[0].id, 4).await,
        Err(Error::Denied)
    ));
    store
        .configure(Allowance {
            enabled: false,
            ..allowance(1)
        })
        .await
        .unwrap();
    assert!(matches!(
        store.status([1; 32], active[0].id, 4).await,
        Err(Error::Denied)
    ));
    let ended = store.withdraw(&active[0], 5).await.unwrap();
    assert_eq!(ended.phase, Phase::Withdrawn);
    assert_eq!(store.live(5).await.unwrap(), active[1..]);
    store.configure(allowance(1)).await.unwrap();
    assert_eq!(store.reserve([1; 32], &request(1), 6).await.unwrap(), ended);
}
