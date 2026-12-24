//! What a rotation plan costs ([`Plan::memberships`]) against the same changes as separate
//! operations, and how long a batch plan holds the exclusive keyhive lock. Instrumentation: it
//! reads the counters the fork and the keyhive driver keep for it, and prints the census.

use std::sync::Arc;

use automerge::ROOT;
use automerge::transaction::Transactable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyline::power::Power;

use super::super::hub_keyhive::Db;
use super::super::multi_individual::hive_of;
use super::super::multi_individual::introduce;
use crate::BigDocHandle;
use crate::BigHive;
use crate::DocEdit;
use crate::MembershipBatch;
use crate::NewDoc;
use crate::OpenOptions;
use crate::Plan;
use crate::Roots;

async fn open(hive: &Arc<BigHive<Db>>, doc: DocumentId) -> BigDocHandle<Db> {
    hive.get_doc(&doc, OpenOptions::default())
        .await
        .expect("the hive runs")
}

fn put(key: &'static str, value: &'static str) -> DocEdit<()> {
    DocEdit::plain(move |tx| tx.put(ROOT, key, value))
}

/// What a rotation cost, from the counters the run and keyhive keep.
#[derive(Debug, Clone, Copy)]
struct Census {
    /// Keyhive reconciliations: an insert that changed readers, which re-reads the readers of
    /// every document the instance holds, before and after.
    reconciles: u64,
    /// Reads of a document's readers from Keyline those reconciliations made.
    readers_reads: u64,
    /// SQLite write leases (transactions) the rotation took.
    write_leases: u64,
    wall: std::time::Duration,
}

struct Counters(u64, u64, u64, std::time::Instant);

impl Counters {
    fn now() -> Self {
        use std::sync::atomic::Ordering::Relaxed;
        Self(
            keyhive_core::keyhive::INSTR_RECONCILES.load(Relaxed),
            keyhive_core::keyhive::INSTR_READERS_READS.load(Relaxed),
            sqlite_rs::INSTR_SQL[0].load(Relaxed),
            std::time::Instant::now(),
        )
    }

    fn since(self) -> Census {
        let now = Self::now();
        Census {
            reconciles: now.0 - self.0,
            readers_reads: now.1 - self.1,
            write_leases: now.2 - self.2,
            wall: self.3.elapsed(),
        }
    }
}

/// A hive of `a` and `members` individuals, with `docs` documents held by an old role of two
/// members, ready to rotate to the `members` as the new roster.
async fn rotation_scene(
    members: u8,
    docs: usize,
) -> (
    Arc<BigHive<Db>>,
    Vec<IndividualId>,
    Vec<DocumentId>,
    GroupId,
) {
    let seeds: Vec<u8> = (1..=members + 3).collect();
    let (hive, who) = hive_of(&seeds).await;
    for other in &who[1..] {
        introduce(&hive, who[0], *other).await;
    }
    let old = hive
        .create_group_with_parents(who[0], vec![])
        .await
        .unwrap();
    for member in &who[1..3] {
        hive.add_member_to_group(who[0], (*member).into(), old, Power::Edit)
            .await
            .unwrap();
    }
    let mut documents = Vec::new();
    for _ in 0..docs {
        let doc = hive.create_doc(who[0], NewDoc::default()).await.unwrap();
        hive.grant_doc_access(who[0], doc, old.into(), Power::Edit)
            .await
            .unwrap();
        documents.push(doc);
    }
    (hive, who, documents, old)
}

/// The census of a rotation of `members` (the new roster) over `docs` documents: one batch plan,
/// and the same changes as separate operations. The rotation is the same either way; what differs
/// is how many times keyhive reconciles the readers of every document it holds.
async fn census(members: u8, docs: usize) -> (Census, Census) {
    let (hive, who, documents, old) = rotation_scene(members, docs).await;
    let a = who[0];
    let roster = &who[3..];
    let ha = open(&hive, documents[0]).await;

    let started = Counters::now();
    let mut batch = MembershipBatch::new();
    let role = batch.found_group(Roots::Admins(vec![]), None);
    for doc in &documents {
        batch.add(role, *doc, Power::Edit);
    }
    for member in roster {
        batch.add(*member, role, Power::Edit);
    }
    for doc in &documents {
        batch.revoke(old, *doc, true);
    }
    let mut plan = Plan::new(&hive);
    plan.edit(&ha, a, put("k", "rotated"));
    plan.memberships(a, batch);
    hive.write_docs(plan).await.expect("the rotation commits");
    let batched = started.since();

    // the same rotation again as single operations, over a second scene of the same shape
    let (hive2, who2, documents2, old2) = rotation_scene(members, docs).await;
    let a2 = who2[0];
    let started = Counters::now();
    let role = hive2.create_group_with_parents(a2, vec![]).await.unwrap();
    for member in &who2[3..] {
        hive2
            .add_member_to_group(a2, (*member).into(), role, Power::Edit)
            .await
            .unwrap();
    }
    for doc in &documents2 {
        hive2
            .grant_doc_access(a2, *doc, role.into(), Power::Edit)
            .await
            .unwrap();
    }
    for doc in &documents2 {
        hive2
            .revoke_doc_access(a2, *doc, old2.into())
            .await
            .unwrap();
    }
    let singly = started.since();
    drop(ha);
    hive.shutdown().await;
    hive2.shutdown().await;
    (batched, singly)
}

/// A batch is ONE keyhive reconciliation however many members and documents it names, where the
/// same changes as separate operations reconcile once each (and take a transaction each).
#[tokio::test]
async fn a_batch_reconciles_once_where_single_operations_reconcile_each() {
    let docs = 5;
    for members in [10_u8, 100] {
        let (batched, singly) = census(members, docs).await;
        let changes = u64::from(members) + 2 * docs as u64;
        eprintln!("census {members} members x {docs} docs ({changes} changes):");
        eprintln!("  batch plan:        {batched:?} (wall {:?})", batched.wall);
        eprintln!("  single operations: {singly:?} (wall {:?})", singly.wall);
        assert_eq!(batched.reconciles, 1, "one reconciliation for the batch");
        assert_eq!(singly.reconciles, changes, "one reconciliation per change");
        // Reconciliation is scoped to affected documents, so adding members to the unattached
        // role reads 0 documents and each single grant/revoke reads only its own document
        // (2 reads per doc x 2 ops = 4 * docs), while the batch reads each affected document
        // once for both grant and revoke combined (2 * docs).
        assert_eq!(
            batched.readers_reads,
            2 * docs as u64,
            "the batch reads each affected document's readers once (before and after)"
        );
        assert!(
            batched.readers_reads * 2 <= singly.readers_reads,
            "the batch reads each affected document once across grant and revoke, not once per op"
        );
        assert!(
            batched.write_leases < singly.write_leases,
            "one transaction, not one per change"
        );
    }
}

/// How long a batch plan holds the exclusive keyhive lock, which is also the single writer's hold:
/// the plan's entries are encrypted inside it, so the hold grows with the entries.
#[tokio::test]
async fn the_lock_a_batch_plan_holds_grows_with_its_documents() {
    for docs in [1_usize, 10, 50] {
        let (hive, who) = hive_of(&[1, 2]).await;
        let [a, b] = [who[0], who[1]];
        introduce(&hive, a, b).await;
        let mut handles = Vec::new();
        for _ in 0..docs {
            let doc = hive.create_doc(a, NewDoc::default()).await.unwrap();
            handles.push(open(&hive, doc).await);
        }
        let mut plan = Plan::new(&hive);
        for handle in &handles {
            plan.edit(handle, a, put("k", "v"));
        }
        let mut batch = MembershipBatch::new();
        let role = batch.found_group(Roots::Admins(vec![]), None);
        batch.add(b, role, Power::Edit);
        plan.memberships(a, batch);
        crate::keyhive_driver::LOCK_HOLDS.lock().unwrap().clear();
        hive.write_docs(plan).await.expect("the plan commits");
        let holds = crate::keyhive_driver::LOCK_HOLDS.lock().unwrap().clone();
        eprintln!("lock hold of a batch plan over {docs} documents: {holds:?}");
        assert!(!holds.is_empty(), "the plan took the exclusive lock");
        drop(handles);
        hive.shutdown().await;
    }
}
