use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_hive::BigHive;
use big_hive::Config;
use big_hive::Embedder;
use big_hive::KeyUnavailable;
use big_hive::PrekeyBundle;
use big_hive::Seed;
use futures::FutureExt;
use futures::future::BoxFuture;
use jiff::Timestamp;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_sqlite::Kek;
use secret_utils_rs::SecretStore;
use sqlite_rs::Database;
use sqlite_rs::test_support;

use super::BidOutcome;
use super::DrawerUse;
use super::RealmError;
use super::Realms;

/// An embedder that serves its seeds and key-encryption keys from [`Realms`], as a node's does.
struct Served {
    db: Database,
    realms: Arc<Realms>,
}

impl Embedder for Served {
    type Db = Database;
    type Keks = Kek;
    type Rng = rand08::rngs::OsRng;

    fn db(&self) -> Database {
        self.db.clone()
    }
    fn clock(&self) -> big_automata::kit::Clock {
        Arc::new(web_time::Instant::now)
    }
    fn wall(&self) -> big_hive::WallClock {
        big_hive::WallClock::system()
    }
    fn rng(&self) -> Self::Rng {
        rand08::rngs::OsRng
    }
    fn seed(&self, who: IndividualId) -> BoxFuture<'_, Result<Seed, KeyUnavailable>> {
        async move { self.realms.seed(who).await }.boxed()
    }
    fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
        async move { self.realms.kek(who).await }.boxed()
    }
}

fn drawer(n: u8) -> DrawerId {
    DrawerId::new(GroupKey([n; 32]))
}

async fn keyring() -> Arc<SecretStore> {
    let store = keyring_core::mock::Store::new().expect("mock keyring");
    Arc::new(
        SecretStore::boot_with_store(store)
            .await
            .expect("secret store"),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_realm_is_minted_per_drawer_served_to_the_hive_and_found_again_after_a_restart() {
    let db = test_support::db(&[]).expect("a database").clone();
    for (table, migrations) in BigHive::<Database>::migrations() {
        db.apply_migrations(table, migrations).await.unwrap();
    }
    let secrets = keyring().await;
    let realms = Arc::new(
        Realms::open(db.clone(), Arc::clone(&secrets), "node-a")
            .await
            .unwrap(),
    );

    let (first, second) = (
        realms
            .mint(
                drawer(1),
                GroupKey([11; 32]),
                &DocId::new([21; 32]),
                DrawerUse::Ordinary,
            )
            .await
            .unwrap(),
        realms
            .mint(
                drawer(2),
                GroupKey([12; 32]),
                &DocId::new([22; 32]),
                DrawerUse::Default,
            )
            .await
            .unwrap(),
    );
    let ids = [first.steward, first.device, second.steward, second.device];
    assert_eq!(
        ids.iter().collect::<std::collections::BTreeSet<_>>().len(),
        4
    );
    assert!(matches!(
        realms
            .mint(
                drawer(1),
                GroupKey([13; 32]),
                &DocId::new([23; 32]),
                DrawerUse::Ordinary
            )
            .await,
        Err(RealmError::Held)
    ));
    assert_eq!(realms.get(drawer(2)).await.unwrap(), Some(second));
    assert_eq!(realms.get(drawer(3)).await.unwrap(), None);

    let raw = async |kind: &str, role: &str, drawer: DrawerId| {
        let (service, name) = realms.keyring_entry(kind, role, &drawer.node().0);
        secrets
            .get_secret(service, &name)
            .await
            .unwrap()
            .expect("the keyring holds the entry")
    };
    for (who, role, of) in [
        (first.steward, "steward", drawer(1)),
        (first.device, "device", drawer(1)),
        (second.steward, "steward", drawer(2)),
        (second.device, "device", drawer(2)),
    ] {
        realms
            .seed(who)
            .await
            .expect("a minted individual has a seed");
        let seed: [u8; 32] = raw("seed", role, of).await.try_into().unwrap();
        let key = ed25519_dalek::SigningKey::from_bytes(&seed);
        assert_eq!(IndividualId::try_from(key.verifying_key()).unwrap(), who);
        realms
            .kek(who)
            .await
            .expect("a minted individual has a key-encryption key");
    }
    let keks = [
        raw("kek", "steward", drawer(1)).await,
        raw("kek", "device", drawer(1)).await,
        raw("kek", "steward", drawer(2)).await,
    ];
    assert_ne!(keks[0], keks[1]);
    assert_ne!(keks[0], keks[2]);

    let stranger =
        IndividualId::try_from(ed25519_dalek::SigningKey::from_bytes(&[9; 32]).verifying_key())
            .unwrap();
    assert!(realms.seed(stranger).await.is_err());

    let hive = BigHive::open(
        Arc::new(Served {
            db: db.clone(),
            realms: Arc::clone(&realms),
        }),
        Config::default(),
    )
    .await;
    realms.register_all(&hive).await.unwrap();
    realms.register_all(&hive).await.unwrap();
    let registered: std::collections::BTreeSet<_> = hive.individuals().into_iter().collect();
    assert_eq!(registered, ids.into_iter().collect());
    hive.shutdown().await;

    let again = Realms::open(db, secrets, "node-a").await.unwrap();
    assert_eq!(again.all().await.unwrap(), vec![first, second]);
    again
        .seed(second.device)
        .await
        .expect("the restarted node serves the same seed");

    let entry = again.realm_entry(drawer(2)).await.unwrap().unwrap();
    assert_eq!(
        (
            entry.descriptor.clone(),
            entry.realm_default,
            entry.lapsed_at
        ),
        (DocId::new([22; 32]), true, None)
    );
    assert_eq!(again.default_entries().await.unwrap(), vec![entry.clone()]);
    again.set_standing(drawer(2), Some(7)).await.unwrap();
    assert_eq!(
        again
            .realm_entry(drawer(2))
            .await
            .unwrap()
            .unwrap()
            .lapsed_at,
        Some(7)
    );
    assert!(
        again.default_entries().await.unwrap().is_empty(),
        "a lapsed realm is no default candidate"
    );

    again.forget(drawer(2)).await.unwrap();
    assert_eq!(again.realm_entry(drawer(2)).await.unwrap(), None);
    for (kind, role) in [
        ("seed", "steward"),
        ("seed", "device"),
        ("kek", "steward"),
        ("kek", "device"),
    ] {
        let (service, name) = again.keyring_entry(kind, role, &drawer(2).node().0);
        assert_eq!(
            again.secrets.get_secret(service, &name).await.unwrap(),
            None
        );
    }
    again
        .seed(first.device)
        .await
        .expect("the other realm is untouched");
}

#[tokio::test(flavor = "multi_thread")]
async fn unbound_proxies_and_invite_individuals_stay_out_of_bound_realms_until_bound() {
    let db = test_support::db(&[]).expect("a database").clone();
    for (table, migrations) in BigHive::<Database>::migrations() {
        db.apply_migrations(table, migrations).await.unwrap();
    }
    let secrets = keyring().await;
    let realms = Arc::new(
        Realms::open(db.clone(), Arc::clone(&secrets), "node-i")
            .await
            .unwrap(),
    );
    let hive = BigHive::open(
        Arc::new(Served {
            db: db.clone(),
            realms: Arc::clone(&realms),
        }),
        Config::default(),
    )
    .await;

    let unbound = realms
        .mint_unbound(
            GroupKey([31; 32]),
            drawer(40),
            drawer(41),
            &DocId::new([42; 32]),
            &DocId::new([52; 32]),
            realms.mint_invite_individual(&hive, true).await.unwrap(),
            None,
            [43; 32],
            [44; 32],
        )
        .await
        .unwrap();
    let bundle = PrekeyBundle::mint_single_prekey(&mut rand08::rngs::OsRng);
    let usher = realms
        .import_invite_individual(&hive, &bundle, true, true)
        .await
        .unwrap();
    let bid_device = realms.mint_invite_individual(&hive, true).await.unwrap();
    // The invite document locates all destinations; no endpoint copies in custody.
    let expiring = realms
        .mint_unbound(
            GroupKey([35; 32]),
            drawer(45),
            drawer(46),
            &DocId::new([47; 32]),
            &DocId::new([53; 32]),
            bid_device,
            Some(Timestamp::from_millisecond(1_700_000_000_000).unwrap()),
            [48; 32],
            [49; 32],
        )
        .await
        .unwrap();
    assert_eq!(
        realms.unbound_realm(unbound.group).await.unwrap().as_ref(),
        Some(&unbound)
    );
    assert_eq!(
        realms.unbound_realm(expiring.group).await.unwrap().as_ref(),
        Some(&expiring)
    );
    assert_eq!(expiring.bid_device, bid_device);
    assert_eq!(expiring.invite_doc, DocId::new([53; 32]));
    assert!(matches!(
        realms
            .bind_unbound(expiring.group, drawer(50), &DocId::new([51; 32]))
            .await,
        Err(RealmError::Expired)
    ));
    assert_eq!(
        expiring.expires_at,
        Some(Timestamp::from_millisecond(1_700_000_000_000).unwrap())
    );
    realms
        .discard_unbound(expiring.group, BidOutcome::Invalid)
        .await
        .unwrap();

    assert!(realms.all().await.unwrap().is_empty());
    assert_eq!(
        realms.unbound_realm(unbound.group).await.unwrap().as_ref(),
        Some(&unbound)
    );
    assert_eq!(
        realms.unbound_realms().await.unwrap(),
        std::slice::from_ref(&unbound)
    );
    assert!(realms.seed(unbound.steward).await.is_ok());
    assert!(realms.seed(unbound.device).await.is_ok());
    assert!(realms.seed(usher).await.is_ok());
    assert!(realms.seed(bid_device).await.is_ok());

    let bound = realms
        .bind_unbound(GroupKey([31; 32]), drawer(50), &DocId::new([51; 32]))
        .await
        .unwrap();
    assert_eq!(bound.steward, unbound.steward);
    assert_eq!(bound.device, unbound.device);
    assert!(realms.unbound_realms().await.unwrap().is_empty());
    assert_eq!(realms.all().await.unwrap(), vec![bound]);
    assert!(realms.seed(bound.device).await.is_ok());

    hive.shutdown().await;
    let removed = Realms::delete_all(&db, &secrets, "node-i").await.unwrap();
    assert_eq!(removed, 10); // Bound realm plus two bid devices and the usher.
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_whose_keyring_lost_a_realms_seed_cannot_open_its_individual() {
    let db = test_support::db(&[]).expect("a database").clone();
    let secrets = keyring().await;
    let realms = Realms::open(db, Arc::clone(&secrets), "node-b")
        .await
        .unwrap();
    let realm = realms
        .mint(
            drawer(4),
            GroupKey([14; 32]),
            &DocId::new([24; 32]),
            DrawerUse::Ordinary,
        )
        .await
        .unwrap();
    let (service, name) = realms.keyring_entry("seed", "device", &drawer(4).node().0);
    assert!(secrets.delete_secret(service, &name).await.unwrap());
    assert!(
        realms.seed(realm.device).await.is_err(),
        "the device's seed is gone"
    );
    assert!(
        realms.seed(realm.steward).await.is_ok(),
        "the steward's is not"
    );
    let other = Realms::open(test_support::db(&[]).unwrap().clone(), secrets, "node-c")
        .await
        .unwrap();
    assert!(other.seed(realm.steward).await.is_err());
}
