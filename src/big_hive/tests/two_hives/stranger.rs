//! Keyhive ingest from a peer with no standing (ADR 005 section 2), over two hives linked with
//! the real handshake.
//!
//! A peer that completed the handshake can put keyhive events in front of a node whether or not
//! anything grants it standing: the connection policy checks that the peer's id is a key
//! (`KeylinePolicy::authorize_connect`), `KeyhiveProtocol::handle_message` checks the message's
//! signature, and `handle_sync_ops` ingests the `ops` of a `SyncOps` whether or not this node
//! asked for them. These tests hand the victim's protocol the frame a hostile peer would send, an
//! unsolicited `SyncOps` signed by the stranger, which is what the node's keyhive handler does
//! with a frame it receives, and assert the safe behaviour: a peer with no standing makes the
//! victim store nothing about documents it is not a member of. The safe behaviour is not
//! implemented, so both tests fail; the failure message says how much the victim stored.
//!
//! The hole is in what the victim stores, which is observable in its rows: CGKA operations,
//! Keyline certificates (the membership graph) and the pending events it keeps for replay.
//!
//! Limit: the two hives exchange contact cards first, as every linked pair does, so the victim
//! knows the stranger as an agent. A truly unknown peer behaves the same, since no step on the
//! path looks at whether the sender is known.

use keyhive_codec::traits::Decode;
use keyhive_core::event::static_event::StaticEvent;
use sedimentree_core::codec::encode::Encode;
use sqlite_rs::Database;
use sqlite_rs::Sql;
use subduction_keyhive::KeyhivePeerId;
use subduction_keyhive::message::Message;

use super::Site;
use super::link_undeclared;
use crate::keyhive_driver::Ref;

/// What a node's keyhive has stored: `(CGKA operations, Keyline certificates, pending events)`.
async fn stored(db: &Database) -> (i64, i64, i64) {
    let count = async |table: &str| -> i64 {
        Sql::new("SELECT count(*) FROM ")
            .ident(table)
            .query(db)
            .await
            .unwrap()
            .one()
            .unwrap()
    };
    (
        count("kh_cgka_op").await,
        count("keyline_certificates").await,
        count("kh_pending_event").await,
    )
}

/// A stranger and a victim, linked, and the keyhive events the stranger holds after founding a
/// document nobody is granted. The victim has none of that document.
async fn stranger_with_a_private_doc(seeds: (u8, u8)) -> (Site, Site, Vec<Vec<u8>>) {
    let (stranger, victim) = (Site::open(&[seeds.0]).await, Site::open(&[seeds.1]).await);
    link_undeclared(&stranger, 0, &victim, 0).await;
    stranger.create(0).await;
    stranger.settled().await;
    victim.settled().await;
    let events = stranger.nodes[0].keyhive_events().await;
    assert!(
        !events.is_empty(),
        "founding a document appends keyhive events"
    );
    (stranger, victim, events)
}

/// Hand the victim an unsolicited `SyncOps` of `ops`, signed by the stranger.
async fn deliver_unsolicited(stranger: &Site, victim: &Site, ops: Vec<Vec<u8>>) -> String {
    let from = KeyhivePeerId::from_bytes(stranger.id(0).to_bytes());
    let message = Message::SyncOps {
        sender_id: from.clone(),
        target_id: KeyhivePeerId::from_bytes(victim.id(0).to_bytes()),
        ops: ops.into_iter().map(Into::into).collect(),
        sync_responder_total: 0,
        sync_requester_total: 0,
    };
    let signed = stranger.nodes[0].sign_keyhive(message.encode()).await;
    victim.nodes[0].handle_keyhive_frame(&from, signed).await
}

#[tokio::test]
async fn stranger_cannot_found_a_document_on_a_peer() {
    let (stranger, victim, events) = stranger_with_a_private_doc((170, 171)).await;
    let before = stored(&victim.db()).await;

    let handled = deliver_unsolicited(&stranger, &victim, events).await;
    victim.settled().await;

    let after = stored(&victim.db()).await;
    assert_eq!(
        before, after,
        "the victim stored the history of a document of a peer with no standing \
         (cgka ops, certificates, pending events); its handler said: {handled}"
    );
}

#[tokio::test]
async fn stranger_cannot_park_pending_events_on_a_peer() {
    let (stranger, victim, events) = stranger_with_a_private_doc((172, 173)).await;
    // Only the CGKA operations: the victim holds no such document, so they can never resolve and
    // are kept pending, in its rows and replayed on every ingest after.
    let ops: Vec<Vec<u8>> = events
        .into_iter()
        .filter(|bytes| {
            matches!(
                StaticEvent::<Ref>::decode(bytes).expect("the stranger's own events decode"),
                StaticEvent::CgkaOperation(_)
            )
        })
        .collect();
    assert!(!ops.is_empty(), "founding a document emits CGKA operations");
    let before = stored(&victim.db()).await;

    let handled = deliver_unsolicited(&stranger, &victim, ops).await;
    victim.settled().await;

    let after = stored(&victim.db()).await;
    assert_eq!(
        before, after,
        "the victim kept events it cannot resolve for a peer with no standing \
         (cgka ops, certificates, pending events); its handler said: {handled}"
    );
}

/// What the closure filter of `docs/scratch/keyhive-closure-filter.md` would add to an ingest, set
/// against what the ingest costs today. A victim of `locals` individuals, each founding `owned`
/// documents (its reach), is handed a stranger's batch of `founded` documents (3 events each, or
/// so). Reported, not asserted, as `census_*` of `tests::costs` are: run with
///
/// ```text
/// cargo nextest run --release -p big_hive --no-capture -E 'test(/census_closure_filter/)'
/// ```
#[tokio::test]
async fn census_closure_filter_cost() {
    use std::collections::BTreeSet;
    use std::sync::atomic::Ordering::Relaxed;

    use beekem::operation::CgkaOperation;
    use keyhive_crypto::identifier::Identifier;
    use keyline::delegation::Delegation;

    use crate::tests::costs::COUNTING;
    use crate::tests::costs::measure;

    let owned = 50;
    for locals in [1_u8, 10] {
        for founded in [10_usize, 100] {
            let seeds: Vec<u8> = (0..locals).map(|n| 100 + n).collect();
            let victim = Site::open(&seeds).await;
            for i in 0..seeds.len() {
                for _ in 0..owned {
                    victim.create(i).await;
                }
            }
            let stranger = Site::open(&[200]).await;
            link_undeclared(&stranger, 0, &victim, 0).await;
            for _ in 0..founded {
                stranger.create(0).await;
            }
            stranger.settled().await;
            victim.settled().await;
            let events = stranger.nodes[0].keyhive_events().await;
            let k = events.len();

            COUNTING.store(true, Relaxed);
            // today: the whole batch is ingested and stored
            let (_, ingest) =
                measure(deliver_unsolicited(&stranger, &victim, events.clone())).await;
            // the filter's reads: the reach of every local individual, in one snapshot
            let db = victim.db();
            let ((reach, _), reads) = measure(async {
                let tx = db.begin_read().await.unwrap();
                let mut reach = BTreeSet::new();
                for who in &victim.who {
                    reach.extend(
                        keyline_sqlite::positive_reach_in(&tx, (*who).into())
                            .await
                            .unwrap(),
                    );
                    reach.insert((*who).into());
                }
                <Database as sqlite_rs::SqliteDb>::end_read(tx)
                    .await
                    .unwrap();
                (reach, ())
            })
            .await;
            // the filter's fixpoint: decode the batch, extend the reach through the batch's own
            // delegations until nothing moves, and keep what names a subject in it
            let (kept, fixpoint) = measure(async {
                let mut reach: BTreeSet<Identifier> = reach.clone();
                let mut delegations = Vec::new();
                let mut docs = Vec::new();
                for bytes in &events {
                    match StaticEvent::<Ref>::decode(bytes).expect("decodes") {
                        StaticEvent::Delegated(signed) => {
                            let d: Delegation = signed.encoded().decode().expect("decodes");
                            delegations.push((d.subject, d.audience));
                        }
                        StaticEvent::CgkaOperation(signed) => {
                            let op: CgkaOperation = signed.encoded().decode().expect("decodes");
                            docs.push(Identifier::from(op.doc_id));
                        }
                        _ => {}
                    }
                }
                loop {
                    let before = reach.len();
                    for (subject, audience) in &delegations {
                        if reach.contains(audience) {
                            reach.insert(*subject);
                        }
                    }
                    if reach.len() == before {
                        break;
                    }
                }
                delegations
                    .iter()
                    .filter(|(s, _)| reach.contains(s))
                    .count()
                    + docs.iter().filter(|d| reach.contains(*d)).count()
            })
            .await;
            COUNTING.store(false, Relaxed);
            eprintln!(
                "COST closure filter, {locals} local individuals owning {owned} docs each, \
                 batch of {k} events: ingest today {:?} / {} allocations; reach reads ({} subjects) \
                 {:?} / {} allocations; decode + fixpoint {:?} / {} allocations ({kept} kept)",
                ingest.wall,
                ingest.allocations,
                reach.len(),
                reads.wall,
                reads.allocations,
                fixpoint.wall,
                fixpoint.allocations,
            );
            stranger.shutdown().await;
            victim.shutdown().await;
        }
    }
}
