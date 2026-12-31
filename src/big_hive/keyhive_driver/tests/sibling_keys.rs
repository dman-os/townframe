//! A hive's individuals are perfectly connected for content: a key one of them holds opens
//! content for, and seals a write on top of it for, any sibling that itself has `Read` standing
//! over the document (`Hive::sibling_keys`). The standing check is the individual's own and fails
//! closed: an individual without it, or one revoked, gets nothing from a sibling.
//!
//! The setup is `keys::concurrent_epoch_pair`: content A under an epoch no one can derive from the
//! CGKA group, reachable only through the key that its descendant B's envelope lists. Whoever
//! reads the descendant learns the key; the sibling holds it only through the sibling.

use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::power::Power;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::Database;
use sqlite_rs::SqliteDb;

use super::keys::concurrent_epoch_pair;
use super::keys::joined;
use super::remote_parents::child_of;
use super::world::DOC;
use super::world::Mine;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::kek;
use super::world::quick;
use crate::cipher::Cipher;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Sealed;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Membership;
use crate::keyhive_driver::Ref;

const SOURCE: u64 = 7;

/// What the pair of changes gives a test.
struct Pair {
    scene: Scene,
    /// The content only reachable through its descendant.
    a: Plain,
    sealed_a: Sealed,
    sealed_b: Sealed,
}

/// The concurrent-epoch pair, and the founder also makes `sibling` a member at `can` (`None`:
/// the founder never hears of it). Answers the pair and what the founder sends `sibling`.
async fn pair_with(
    world: &World<Database>,
    sibling: IndividualId,
    can: Option<Power>,
) -> (Pair, Vec<StaticEvent<Ref>>) {
    let (scene, a, _, sealed_a, sealed_b) = concurrent_epoch_pair(world).await;
    let mut for_sibling = Vec::new();
    if let Some(can) = can {
        world.introduce_to(sibling, &scene.founder).await;
        scene
            .founder
            .add_member(Identifier::from(sibling), scene.doc, can)
            .await
            .expect("the founder adds the sibling");
        for_sibling = scene
            .founder
            .events_for_agent(Identifier::from(sibling))
            .await
            .expect("the founder serves the sibling")
            .into_values()
            .map(StaticEvent::from)
            .collect();
    }
    (
        Pair {
            scene,
            a,
            sealed_a,
            sealed_b,
        },
        for_sibling,
    )
}

/// `sibling` takes in what the founder sent it; the document is the one machine's `DOC`.
async fn join_as(a_handle: &Mine, sibling: IndividualId, events: &[StaticEvent<Ref>]) -> Mine {
    let handle = a_handle.as_(sibling);
    if !events.is_empty() {
        handle.ingest(SOURCE + 1, events).await.unwrap();
    }
    handle
}

/// Whether `who`'s own store holds a key for `content` of `doc`: cached, learned.
async fn stored(
    world: &World<Database>,
    who: IndividualId,
    doc: DocumentId,
    content: CommitId,
) -> (bool, bool) {
    let store = keyhive_sqlite::SqliteKeyhiveStore::<Ref, _>::new(world.db.clone(), who, kek());
    let reader = world.db.begin_read().await.unwrap();
    let session = store.session(&reader);
    let content = *content.as_bytes();
    let held = (
        session
            .get_cached_content_key(doc, &content)
            .await
            .unwrap()
            .is_some(),
        session
            .get_learned_content_key(doc, &content)
            .await
            .unwrap()
            .is_some(),
    );
    Database::end_read(reader).await.unwrap();
    held
}

/// What `who`'s own instance opens of `sealed`: the hive's decryption asks the individual that
/// stands and holds a leaf, so a sibling's own opening (which borrows the keys of the others it
/// is authorized by, `shared_keys`) is asked of the driver's hive directly.
async fn opened_as(
    world: &World<Database>,
    who: IndividualId,
    doc: DocumentId,
    sealed: Sealed,
) -> Result<Vec<Opened>, crate::cipher::Refused> {
    use crate::keyhive_driver::hive::Decrypted;
    world
        .hive
        .decrypt(who, doc, vec![sealed.blob])
        .await
        .map(|items| {
            items
                .into_iter()
                .map(|item| match item {
                    Decrypted::Plain(bytes) => Opened::Plain(bytes),
                    Decrypted::NoKey => Opened::NoKey,
                })
                .collect()
        })
        .map_err(|_| crate::cipher::Refused)
}

/// A reads the descendant and so learns the key of the content before it.
async fn a_learns(a_handle: &Mine, pair: &Pair) {
    let opened = a_handle
        .decrypt(DOC, vec![pair.sealed_b.clone(), pair.sealed_a.clone()])
        .await
        .expect("A opens the batch");
    assert!(opened.iter().all(|item| matches!(item, Opened::Plain(_))));
}

/// B, an authorized sibling, opens content whose key only A holds. Alone, B cannot: the epoch is
/// one no one derives and B has read nothing that lists the key. After A learns it through the
/// descendant, B opens it without the descendant and keeps the key as its own.
#[tokio::test]
async fn an_authorized_sibling_opens_content_whose_key_only_another_holds() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let (pair, for_b) = pair_with(&world, b, Some(Power::Edit)).await;
    driven(&world, quick(), async |a_handle, _notices| {
        joined(&a_handle, &pair.scene).await;
        join_as(&a_handle, b, &for_b).await;
        assert_eq!(
            opened_as(&world, b, pair.scene.doc, pair.sealed_a.clone()).await,
            Ok(vec![Opened::NoKey]),
            "no one holds the key yet"
        );

        a_learns(&a_handle, &pair).await;
        assert_eq!(
            stored(&world, b, pair.scene.doc, pair.a.head).await,
            (false, false)
        );
        assert_eq!(
            opened_as(&world, b, pair.scene.doc, pair.sealed_a.clone()).await,
            Ok(vec![Opened::Plain(pair.a.bytes.clone())]),
            "B uses the key A learned"
        );
        assert_eq!(
            stored(&world, b, pair.scene.doc, pair.a.head).await,
            (true, true),
            "B keeps it under its own scope, so it outlives A's instance"
        );
    })
    .await;
}

/// B writes on top of heads whose content only A could open: keyhive refuses a write whose
/// predecessor has no key (`NoKeyForPredecessor`), and B has none until it may use A's.
#[tokio::test]
async fn an_authorized_sibling_seals_a_write_on_heads_only_another_read() {
    // Under browser exclusion, a writer queued before the embedder's realm lookup
    // cannot proceed if sibling discovery still holds its own read snapshot.
    let runtime = sqlite_rs::SqliteRuntime::new(sqlite_rs::RuntimeConfig {
        web_rules: true,
        workers: 2,
        ..Default::default()
    });
    let db = runtime.ephemeral(crate::MIGRATIONS).unwrap();
    crate::executor::suite::migrate(&db).await;
    let world = World::on(db).await;
    let b = world.add_individual().await;
    let (pair, for_b) = pair_with(&world, b, Some(Power::Edit)).await;
    driven(&world, quick(), async |a_handle, _notices| {
        joined(&a_handle, &pair.scene).await;
        let b_handle = join_as(&a_handle, b, &for_b).await;
        world.keys.writer_before_kek(&world.db);
        let on_a = child_of(&[pair.a.head], 9);
        assert!(
            b_handle
                .prepare_encrypt(DOC, vec![on_a.clone()])
                .await
                .is_err(),
            "no one holds the key of the predecessor yet"
        );

        a_learns(&a_handle, &pair).await;
        let prepared = b_handle
            .prepare_encrypt(DOC, vec![on_a])
            .await
            .expect("B names a predecessor whose key only A held");
        b_handle.settle(prepared.token, false);
        assert_eq!(
            stored(&world, b, pair.scene.doc, pair.a.head).await,
            (true, false),
            "the predecessor's key is B's own now, as a cached key (not a learned one)"
        );
    })
    .await;
}

/// Fail-closed: an individual that stands over the document at `Relay` only (it syncs ciphertext,
/// it does not read) or not at all gets nothing from A, however much A holds, and nothing is
/// copied into its store.
#[tokio::test]
async fn a_sibling_without_read_standing_neither_opens_nor_writes() {
    for can in [Some(Power::Relay), None] {
        let world = World::on(fresh_db().await).await;
        let c = world.add_individual().await;
        let (pair, for_c) = pair_with(&world, c, can).await;
        driven(&world, quick(), async |a_handle, _notices| {
            joined(&a_handle, &pair.scene).await;
            a_learns(&a_handle, &pair).await;
            let c_handle = join_as(&a_handle, c, &for_c).await;

            let opened = opened_as(&world, c, pair.scene.doc, pair.sealed_a.clone()).await;
            assert!(
                matches!(opened.as_deref(), Ok([Opened::NoKey]) | Err(_)),
                "C ({can:?}) opened what only A holds: {opened:?}"
            );
            assert!(
                c_handle
                    .prepare_encrypt(DOC, vec![child_of(&[pair.a.head], 9)])
                    .await
                    .is_err(),
                "C ({can:?}) wrote on a head only A holds the key of"
            );
            assert_eq!(
                stored(&world, c, pair.scene.doc, pair.a.head).await,
                (false, false),
                "nothing of A's was copied to C ({can:?})"
            );
        })
        .await;
    }
}

/// A revoked individual cannot use a sibling's key once the revocation commits: the standing is
/// read from the committed Keyline with revocations counted. B was an editor, A (an admin) revokes
/// it, and what A holds stays closed to B.
#[tokio::test]
async fn a_revoked_sibling_cannot_use_another_individuals_keys() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let (pair, for_b) = pair_with(&world, b, Some(Power::Edit)).await;
    driven(&world, quick(), async |a_handle, _notices| {
        joined(&a_handle, &pair.scene).await;
        let b_handle = join_as(&a_handle, b, &for_b).await;
        a_learns(&a_handle, &pair).await;

        a_handle
            .membership(Membership::Revoke {
                who: Identifier::from(b),
                resource: MemberedId::DocumentId(pair.scene.doc),
                retain_others: false,
            })
            .await
            .expect("A, an admin, revokes B");

        let opened = opened_as(&world, b, pair.scene.doc, pair.sealed_a.clone()).await;
        assert!(
            matches!(opened.as_deref(), Ok([Opened::NoKey]) | Err(_)),
            "B opened content with A's key after its revocation: {opened:?}"
        );
        assert!(
            b_handle
                .prepare_encrypt(DOC, vec![child_of(&[pair.a.head], 9)])
                .await
                .is_err(),
            "B wrote after its revocation"
        );
        assert_eq!(
            stored(&world, b, pair.scene.doc, pair.a.head).await,
            (false, false),
            "nothing of A's was copied to the revoked B"
        );
    })
    .await;
}

/// The individual a document's decryptions go to is remembered, and it is chosen among the
/// registered ones. Content asked for while A was unregistered went to B, which does not open it;
/// once A is registered again it goes back to A.
#[tokio::test]
async fn content_goes_back_to_the_individual_that_opens_it_once_it_is_registered() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let (pair, for_b) = pair_with(&world, b, Some(Power::Read)).await;
    driven(&world, quick(), async |a_handle, _notices| {
        joined(&a_handle, &pair.scene).await;
        join_as(&a_handle, b, &for_b).await;
        a_learns(&a_handle, &pair).await;

        SqliteKeyhiveStore::<Ref, _>::forget_individual(&world.db, world.us)
            .await
            .unwrap();
        a_handle.individuals_changed();
        assert_eq!(
            a_handle.decrypt(DOC, vec![pair.sealed_a.clone()]).await,
            Ok(vec![Opened::NoKey])
        );

        let tx = world.db.begin_write().await.unwrap();
        SqliteKeyhiveStore::<Ref, _>::new(world.db.clone(), world.us, kek())
            .session(&tx)
            .register_individual()
            .await
            .unwrap();
        <Database as SqliteDb>::commit(tx).await.unwrap();
        a_handle.individuals_changed();
        assert_eq!(
            a_handle.decrypt(DOC, vec![pair.sealed_a.clone()]).await,
            Ok(vec![Opened::Plain(pair.a.bytes.clone())])
        );
    })
    .await;
}
