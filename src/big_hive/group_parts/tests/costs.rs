//! What the group-part worker costs the single writer: a part declared over D documents, its
//! rescan after one revocation reaches all of them, and its undeclaration, each with the rows it
//! wrote, the writes it made and the longest the writer was held by one of them (the design's `T`,
//! `b` and `max_declared`; here they are [`Tuning::rescan_over`], [`Tuning::chunk`] and the part
//! count `k`). A document is held by its tree and reached through one group whose standing the
//! declared principals hold, so `k` parts each list the same `D` documents. Counts do not depend on
//! the machine, wall time and holds do: take them in release (see
//! `docs/scratch/big-hive-cost-census.md`).
//!
//!   BIG_HIVE_COSTS_PART_DOCS=200,2000   D
//!   BIG_HIVE_COSTS_PART_COUNT=1,10      k
//!   BIG_HIVE_COSTS_CHUNKS=250           the worker's chunk, `b`

use ed25519_dalek::SigningKey;
use keyhive_crypto::verified::Verified;
use keyline::certificate::CertificateId;
use keyline::certificate::VerifiedCertificate;
use keyline::revocation::Revocation;

use super::*;
use crate::tests::costs::Probe;

fn sizes(variable: &str, default: &[usize]) -> Vec<usize> {
    std::env::var(variable).map_or_else(
        |_| default.to_vec(),
        |value| {
            value
                .split(',')
                .map(|size| size.parse().expect("a size"))
                .collect()
        },
    )
}

fn key(index: usize) -> SigningKey {
    let mut seed = [0x5A; 32];
    seed[..8].copy_from_slice(&(index as u64).to_le_bytes());
    SigningKey::from(seed)
}

/// `D` documents granted to one group by the documents themselves, the group granted to each of
/// `k` principals by itself, and a tree held for every document. Answers the principals, and the
/// digest of the first principal's grant (to revoke it).
async fn fixture<D: SqliteDb>(
    world: &World<D>,
    docs: usize,
    parts: usize,
) -> (Vec<Identifier>, Digest<Delegation>, SigningKey) {
    let group = key(0);
    let group_id = Identifier::from(&group);
    let principals: Vec<Identifier> = (0..parts).map(|n| Identifier::from(&key(1 + n))).collect();
    let mut certificates: Vec<VerifiedCertificate<()>> = Vec::new();
    let mut first = None;
    for principal in &principals {
        let grant =
            Verified::sign_sync(&Delegation::new(*principal, group_id, Power::Read), &group)
                .expect("a key signs");
        first.get_or_insert(grant.digest());
        certificates.push(grant.into());
    }
    let documents: Vec<Identifier> = (0..docs)
        .map(|n| Identifier::from(&key(1 + parts + n)))
        .collect();
    for (n, document) in documents.iter().enumerate() {
        certificates.push(
            Verified::sign_sync(
                &Delegation::new(group_id, *document, Power::Read),
                &key(1 + parts + n),
            )
            .expect("a key signs")
            .into(),
        );
    }
    Keyline::<Sendable>::insert(&world.keyline, certificates)
        .await
        .unwrap();
    world
        .parts
        .policy_changed(big_automata::part_store::PolicyChange::Any);
    for document in &documents {
        world.tree(*document, true).await;
    }
    (principals, first.expect("a part"), group)
}

/// The rows the parts hold: members live or removed, and the log's size on disk is theirs.
async fn rows<D: SqliteDb>(world: &World<D>, principals: &[Identifier]) -> usize {
    let mut rows = 0;
    for principal in principals {
        rows += world.rows(&world.parts, &group_part(*principal)).await;
        rows += world
            .rows(
                &world.parts.heads(),
                &frontier_part(&group_part(*principal)),
            )
            .await;
    }
    rows
}

#[tokio::test]
async fn census_a_part_declared_over_documents_then_revoked_then_undeclared() {
    for chunk in sizes("BIG_HIVE_COSTS_CHUNKS", &[250]) {
        for docs in sizes("BIG_HIVE_COSTS_PART_DOCS", &[100, 400]) {
            for parts in sizes("BIG_HIVE_COSTS_PART_COUNT", &[1, 4]) {
                let dir = tempfile::tempdir().unwrap();
                let config = Config {
                    tuning: Tuning {
                        chunk,
                        ..Tuning::default()
                    },
                    ..Config::default()
                };
                let mut world = World::open_with(
                    file_db(&dir.path().join("hive.sqlite")).await,
                    GroupScope::All,
                    config,
                )
                .await;
                let (principals, grant, group) = fixture(&world, docs, parts).await;
                let label = format!("D={docs} k={parts} b={chunk}");

                // backfill: every declared part walks the keyline and the arrivals from 0
                let probe = Probe::start();
                world.declare(&principals).await;
                world.quiesce().await;
                let backfill = probe.stop();
                let written = rows(&world, &principals).await;
                backfill.instr(&format!("declare {label}"), docs);
                eprintln!(
                    "COST declare {label}: {:?} to ready, {written} rows ({:.0} rows/s), {} write leases, longest writer hold {:?} (total {:?}), cpu {} ms",
                    backfill.wall,
                    written as f64 / backfill.wall.as_secs_f64(),
                    backfill.write_leases,
                    backfill.hold_max,
                    backfill.hold_total,
                    backfill.cpu_ms,
                );

                // a revocation reaching every document of the first part: the rescan removes them
                let revocation: VerifiedCertificate<()> =
                    Verified::sign_sync(&Revocation::<()>::new(grant), &group)
                        .expect("a key signs")
                        .into();
                assert!(matches!(revocation.id(), CertificateId::Revocation(_)));
                let probe = Probe::start();
                Keyline::<Sendable>::insert(&world.keyline, vec![revocation])
                    .await
                    .unwrap();
                world
                    .parts
                    .policy_changed(big_automata::part_store::PolicyChange::Any);
                world.quiesce().await;
                let rescan = probe.stop();
                rescan.instr(&format!("revoke {label}"), docs);
                eprintln!(
                    "COST revoke the group from the first part {label}: {:?} to ready, {} write leases, longest writer hold {:?}, cpu {} ms",
                    rescan.wall, rescan.write_leases, rescan.hold_max, rescan.cpu_ms,
                );

                // the drop: one transaction over every row of the parts
                let held = rows(&world, &principals).await;
                let probe = Probe::start();
                world.undeclare(&principals).await;
                world.quiesce().await;
                let undeclare = probe.stop();
                undeclare.instr(&format!("undeclare {label}"), docs);
                eprintln!(
                    "COST undeclare {label}: {:?}, dropped {held} rows, {} write leases, longest writer hold {:?}, cpu {} ms",
                    undeclare.wall, undeclare.write_leases, undeclare.hold_max, undeclare.cpu_ms,
                );
                assert_eq!(rows(&world, &principals).await, 0, "the drop leaves no row");
                world.stop().await.expect("the worker ends cleanly");
            }
        }
    }
}
