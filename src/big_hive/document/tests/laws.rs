//! One named test per law of the [parent module](crate::document), each a short script of the
//! simulation's rig checked against the oracle world. The rig checks every law after every step
//! as well, so a script also fails if it breaks a law it was not written for.

use std::collections::BTreeSet;

use crate::document::ActorOf;
use crate::document::sim::Sim;
use crate::document::sim::WriteKind;

fn keys(keys: &[&str]) -> BTreeSet<String> {
    keys.iter().map(ToString::to_string).collect()
}

/// A rig with document 0 open and live: hydrated, nothing in flight.
fn live() -> Sim {
    let mut sim = Sim::new(1, None);
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", false));
    sim.deliver_all();
    sim
}

#[test]
fn law_1_readers_see_only_committed_state() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    // the change is made, out for encryption, and nobody may look at the document
    assert_eq!(sim.in_flight(0), ["encrypt"]);
    sim.read(0);
    assert_eq!(sim.unanswered(), 2, "the read waits for the write");
    assert!(sim.complete_kind(0, "encrypt", false));
    assert_eq!(sim.in_flight(0), ["commit"]);
    assert_eq!(sim.unanswered(), 2, "and still waits: nothing is committed");
    // the commit lands: the write is answered, then the read, which sees it
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.unanswered(), 0);
    assert_eq!(sim.live(0), Some(keys(&["l1"])));
    assert_eq!(sim.world.visible(0), keys(&["l1"]));
}

/// A failed commit leaves readers seeing only committed state: the live document is rebuilt
/// from committed state, and the reads that waited are served from that.
#[test]
fn law_1_a_failed_commit_leaves_readers_with_committed_state_only() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    sim.read(0);
    assert!(sim.complete_kind(0, "commit", true));
    // the document with the uncommitted change is gone, and the read waits for a new one
    assert_eq!(sim.live(0), None);
    // a commit that failed may have landed: a fresh actor first
    assert!(sim.complete_kind(0, "actor", false));
    assert_eq!(sim.in_flight(0), ["hydrate"]);
    assert_eq!(
        sim.unanswered(),
        1,
        "the write is answered, the read is not"
    );
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(
        sim.unanswered(),
        0,
        "the rig checked the read saw no uncommitted key"
    );
    assert_eq!(sim.live(0), Some(keys(&[])));
    assert_eq!(sim.world.visible(0), keys(&[]));
    // a later write is made on the rebuilt document and lands
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.live(0), Some(keys(&["l2"])));
}

/// A commit that landed but was reported failed: the new document shows it, and the next write
/// takes a fresh actor.
#[test]
fn law_2_a_commit_that_landed_but_was_reported_failed() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_undecided(0, true));
    assert_eq!(sim.live(0), None);
    assert_eq!(
        sim.in_flight(0),
        ["actor"],
        "waits for a fresh actor before it hydrates"
    );
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "actor", false));
    assert!(sim.complete_kind(0, "hydrate", false));
    // the write that was reported failed is there: it landed. The next one is being made on it.
    assert_eq!(sim.world.visible(0), keys(&["l1"]));
    assert_eq!(sim.live(0), Some(keys(&["l1", "l2"])));
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.world.visible(0), keys(&["l1", "l2"]));
}

/// Law 12 is per writer: one machine serves two writers, each under an actor of its own. A commit
/// by the first that failed gets another actor for it alone: the second's next change stays under
/// its own actor, and the first's next change is made under the replacement.
#[test]
fn law_12_a_failed_commit_replaces_the_actor_of_its_writer_alone() {
    let mut sim = live();
    sim.writers = 2;
    // the writers take turns by ticket: writer 1, then writer 0, then writer 1 again
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", true));
    assert_eq!(
        sim.in_flight(0),
        ["actor"],
        "waits for a fresh actor before it hydrates"
    );
    sim.write(0, WriteKind::Normal);
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "actor", false));
    assert!(sim.complete_kind(0, "hydrate", false));
    for _ in 0..2 {
        assert!(sim.complete_kind(0, "encrypt", false));
        assert!(sim.complete_kind(0, "commit", false));
    }
    assert_eq!(
        sim.made_under,
        [(0, 1, 0xa0), (0, 0, 0xa0), (0, 1, 0xa1)],
        "writer 1 on its base, writer 0 on its base (the failed commit was not its), writer 1 on \
         the replacement"
    );
    assert_eq!(sim.world.visible(0), keys(&["l2", "l3"]));
}

/// A writer whose own change the live document was given and does not hold (it waits behind a
/// change that never came) takes another actor before its first write: its actor was not known
/// before that write, so the machine keeps the actors of the changes it holds back and finds out
/// then. Another writer's first write is not held up.
#[test]
fn law_12_a_writer_whose_own_change_is_held_back_takes_another_actor_before_it_writes() {
    use automerge::ActorId;
    use automerge::Automerge;
    use automerge::ROOT;
    use automerge::transaction::Transactable;

    use crate::document::Command;
    use crate::document::Config;
    use crate::document::Document;
    use crate::document::Edit;
    use crate::document::Materialized;
    use crate::document::Outcome;
    use crate::document::Start;
    use crate::document::tests::writer;

    let (first, second) = (writer(0), writer(1));
    // the second writer's actor is [2]; its second change is all the hydration gives, and the
    // first, which it depends on, is not there
    let mut author = Automerge::new().with_actor(ActorId::from(vec![2]));
    let mut changes = vec![];
    for key in ["a", "b"] {
        let mut tx = author.transaction();
        tx.put(ROOT, key, 0_i64).expect("the author writes");
        tx.commit();
        changes.push(
            author
                .get_last_local_change()
                .expect("the change just made"),
        );
    }
    let mut doc = Document::<()>::new(
        Config::default(),
        Start {
            generation: 1,
            actors: crate::document::ActorOf::new(move |by| {
                ActorId::from(vec![if by == first { 1 } else { 2 }])
            }),
            readable: true,
            heads: true,
            known_rev: 1,
            epoch: 0,
            frontier_epoch: 0,
            frontier_rev: 0,
        },
    );
    let put = |key: &'static str| {
        Edit::new(move |tx| {
            tx.put(ROOT, key, 1_i64)?;
            Ok(())
        })
    };
    let now = web_time::Instant::now();
    let mut out = vec![];
    let handle = doc.opened();
    doc.flush(now, &mut out);
    let [Command::Hydrate { call }] = out[..] else {
        panic!("a handle hydrates: {out:?}");
    };
    // what a hydrated, readable document asks beside its writes: the frontier is published and
    // the checkpoint question asked, and a write waits for the publication
    let background = |doc: &mut Document<()>, out: &mut Vec<Command<()>>| {
        for command in std::mem::take(out) {
            match command {
                Command::PublishFrontier { call, .. } => doc.published(call, Outcome::Done(())),
                Command::Cover { call } => doc.covered(call, Outcome::Done(())),
                _ => {}
            }
        }
        doc.flush(now, out);
    };
    let materialized = Materialized {
        changes: changes[1..].to_vec(),
        bundles: vec![],
        rev: 1,
        frontier: Default::default(),
        blocked: vec![],
        withheld: false,
    };
    doc.hydrated(call, Outcome::Done(materialized.clone()));
    out.clear();
    doc.flush(now, &mut out);
    background(&mut doc, &mut out);

    // the first writer is not the one whose change is held back: its write goes out
    doc.write(1, handle, first, put("x"));
    out.clear();
    doc.flush(now, &mut out);
    let [Command::PrepareEncrypt { call, by, changes }] = &out[..] else {
        panic!("the first writer's change is encrypted: {out:?}");
    };
    assert_eq!(*by, first);
    assert_eq!(
        automerge::Change::from_bytes(changes[0].bytes.clone())
            .expect("a change")
            .actor_id(),
        &ActorId::from(vec![1]),
        "under its own actor"
    );
    doc.encrypted(*call, Outcome::Failed);
    out.clear();
    doc.flush(now, &mut out);
    assert!(
        !out.iter()
            .any(|command| matches!(command, Command::NewActor { .. })),
        "a refused encryption wrote nothing, so no actor is at risk: {out:?}"
    );
    // the machine hydrates again
    let Some(Command::Hydrate { call }) = out
        .iter()
        .find(|command| matches!(command, Command::Hydrate { .. }))
    else {
        panic!("the failed write is forgotten with the document: {out:?}");
    };
    doc.hydrated(*call, Outcome::Done(materialized.clone()));
    out.clear();
    doc.flush(now, &mut out);
    background(&mut doc, &mut out);

    // the second writer's own change is held back, so it takes another actor first
    doc.write(2, handle, second, put("y"));
    out.clear();
    doc.flush(now, &mut out);
    let [Command::NewActor { call, by }] = &out[..] else {
        panic!("a writer whose change is held back asks for another actor: {out:?}");
    };
    assert_eq!(*by, second);
    doc.actor_assigned(*call, ActorId::from(vec![3]));
    out.clear();
    doc.flush(now, &mut out);
    let [Command::Hydrate { call }] = out[..] else {
        panic!("it hydrates again under the new actor: {out:?}");
    };
    doc.hydrated(call, Outcome::Done(materialized));
    out.clear();
    doc.flush(now, &mut out);
    // (the write is queued, so nothing is published ahead of it)
    let [Command::PrepareEncrypt { by, changes, .. }] = &out[..] else {
        panic!("and then writes: {out:?}");
    };
    assert_eq!(*by, second);
    assert_eq!(
        automerge::Change::from_bytes(changes[0].bytes.clone())
            .expect("a change")
            .actor_id(),
        &ActorId::from(vec![3]),
        "under the actor it was given, not the one whose change is held back"
    );
}

/// A commit reported failed that only runs later: the next write was made after a hydration
/// that did not have it. Under the old actor the two would share a sequence number; under the
/// fresh one they sit side by side.
#[test]
fn law_2_a_commit_that_was_reported_failed_runs_later() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_undecided(0, false));
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "actor", false));
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(
        sim.live(0),
        Some(keys(&["l2"])),
        "the first has not run yet"
    );
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    sim.land_zombies();
    sim.quiesce();
    assert_eq!(sim.world.visible(0), keys(&["l1", "l2"]));
    assert_eq!(sim.live(0), Some(keys(&["l1", "l2"])));
}

#[test]
fn law_1_a_failed_encryption_is_forgotten_too() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", true));
    assert_eq!(sim.live(0), None);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.live(0), Some(keys(&[])));
}

#[test]
fn law_1_an_aborted_plan_is_forgotten() {
    let mut sim = live();
    sim.plan_prepare_writes(0b01);
    assert_eq!(sim.finishable().len(), 1);
    sim.plan_finish(0, false);
    assert_eq!(
        sim.live(0),
        None,
        "the document with the plan's change is gone"
    );
    assert!(sim.complete_kind(0, "actor", false));
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.live(0), Some(keys(&[])));
    assert_eq!(sim.world.visible(0), keys(&[]));
    sim.plan_prepare_writes(0b01);
    sim.plan_finish(0, true);
    assert_eq!(sim.live(0), Some(keys(&["l2"])), "a committed plan is kept");
}

/// An external author's change goes through the same path as a write: held until committed,
/// forgotten if the commit fails, and a repeat is a no-op.
#[test]
fn law_1_an_ingested_change_is_visible_only_once_committed() {
    let mut sim = live();
    sim.ingest(0, false, 1);
    sim.read(0);
    assert_eq!(sim.in_flight(0), ["encrypt"]);
    assert_eq!(sim.unanswered(), 2);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", true));
    assert_eq!(sim.live(0), None);
    assert!(sim.complete_kind(0, "actor", false));
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.live(0), Some(keys(&[])));
    // sent again, it lands
    sim.ingest(0, true, 1);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.live(0), Some(keys(&["e1"])));
    // and sent a third time it changes nothing: no call at all
    sim.ingest(0, true, 1);
    assert!(sim.in_flight(0).is_empty());
    assert_eq!(sim.unanswered(), 0);
}

/// Every change of a burst may head a fragment, tested alike and in order: the changes whose hash is
/// of a boundary depth carry a bundle and no other does, a later change's bundle holds the earlier
/// changes of the same burst it covers (it is built after them), and the one commit lands them all
/// with their fragments (the rig checks the landing against the metric).
#[test]
fn law_13_every_change_of_a_burst_that_is_a_boundary_carries_its_fragment() {
    let mut sim = live();
    sim.ingest(0, false, 48);
    let drafts = sim.encrypting(0);
    assert_eq!(drafts.len(), 48);
    let heads: Vec<automerge::ChangeHash> = drafts
        .iter()
        .map(|draft| {
            automerge::Change::from_bytes(draft.bytes.clone())
                .expect("a change")
                .hash()
        })
        .collect();
    let bundled: Vec<usize> = (0..drafts.len())
        .filter(|at| drafts[*at].fragment.is_some())
        .collect();
    assert!(
        bundled.len() >= 2,
        "the burst crosses several boundaries: {bundled:?}"
    );
    for at in bundled {
        let bundle = drafts[at].fragment.as_ref().expect("filtered");
        let covered: BTreeSet<automerge::ChangeHash> =
            automerge::Bundle::try_from(bundle.bytes.as_slice())
                .expect("a bundle decodes")
                .to_changes()
                .expect("a bundle holds changes")
                .iter()
                .map(automerge::Change::hash)
                .collect();
        assert!(
            covered.contains(&heads[at]),
            "the bundle of change {at} holds its head"
        );
        // The burst is a chain, so a change after the first depends on the one before it: that one
        // is in the bundle (the fragment was built after it, in order) or just outside it, as the
        // boundary the fragment depends on.
        if at > 0 {
            assert!(
                covered.contains(&heads[at - 1]) || bundle.boundary.contains(&heads[at - 1]),
                "the bundle of change {at} covers the earlier change of its burst it depends on"
            );
        }
    }
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.unanswered(), 0);
}

/// A burst of `count` changes is one write: one encryption of the whole batch, one commit (one
/// revision of the tree), one answer. Zero changes is no write at all.
#[test]
fn law_14_a_burst_is_one_encryption_and_one_commit_whatever_its_size() {
    for count in [1u64, 2, 5] {
        let mut sim = live();
        let before = sim.world.tree_rev(0);
        sim.ingest(0, false, count);
        assert_eq!(
            sim.in_flight(0),
            ["encrypt"],
            "{count} changes, one encryption"
        );
        assert!(sim.complete_kind(0, "encrypt", false));
        assert_eq!(sim.in_flight(0), ["commit"], "{count} changes, one commit");
        assert_eq!(sim.unanswered(), 1, "not answered before the commit");
        assert!(sim.complete_kind(0, "commit", false));
        assert_eq!(sim.unanswered(), 0);
        assert!(sim.in_flight(0).is_empty());
        assert_eq!(
            sim.world.tree_rev(0),
            before + 1,
            "{count} changes landed at one revision"
        );
        let all: Vec<String> = (1..=count).map(|key| format!("e{key}")).collect();
        let all: Vec<&str> = all.iter().map(String::as_str).collect();
        assert_eq!(sim.live(0), Some(keys(&all)));
    }
}

#[test]
fn law_14_a_burst_of_none_makes_no_call() {
    let mut sim = live();
    let before = sim.world.tree_rev(0);
    sim.ingest(0, false, 0);
    assert!(sim.in_flight(0).is_empty());
    assert_eq!(sim.unanswered(), 0, "answered at once");
    assert_eq!(sim.world.tree_rev(0), before);
}

/// A failed batch lands none of it, and the burst sent again lands whole.
#[test]
fn law_14_a_burst_whose_commit_fails_lands_none_of_it() {
    let mut sim = live();
    sim.ingest(0, false, 3);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", true));
    assert_eq!(sim.world.visible(0), keys(&[]), "no prefix landed");
    assert!(sim.complete_kind(0, "actor", false));
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.live(0), Some(keys(&[])));
    sim.ingest(0, true, 3);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.world.visible(0), keys(&["e1", "e2", "e3"]));
}

/// The process dies with the batch's commit in flight: the store holds all of the burst or none
/// of it, whichever way the transaction went, and the rig checks it after every step.
#[test]
fn law_14_a_crash_mid_batch_leaves_the_burst_whole_or_absent() {
    for landed in [0, 1] {
        let mut sim = live();
        sim.ingest(0, false, 3);
        assert!(sim.complete_kind(0, "encrypt", false));
        assert_eq!(sim.in_flight(0), ["commit"]);
        sim.crash(landed);
        let expected = if landed == 1 {
            keys(&["e1", "e2", "e3"])
        } else {
            keys(&[])
        };
        assert_eq!(sim.world.visible(0), expected);
        // whatever landed, the author sending the burst again ends with all of it
        sim.ingest(0, true, 3);
        sim.quiesce();
        assert_eq!(sim.world.visible(0), keys(&["e1", "e2", "e3"]));
    }
}

/// automerge is a CRDT: remote changes are applied while a write is in flight. If the write
/// then fails, the new document has the durable remote change and not the local one.
#[test]
fn law_1_remote_changes_are_applied_during_a_write_and_survive_its_failure() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    sim.read(0);
    sim.remote_write(0, true);
    sim.deliver_all();
    assert_eq!(sim.in_flight(0), ["encrypt", "decrypt"]);
    assert!(sim.complete_kind(0, "decrypt", false));
    assert_eq!(
        sim.live(0),
        Some(keys(&["l1", "r1"])),
        "applied alongside the write"
    );
    assert_eq!(sim.unanswered(), 2, "the read still waits");
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", true));
    assert!(sim.complete_kind(0, "actor", false));
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.live(0), Some(keys(&["r1"])));
    assert_eq!(sim.unanswered(), 0);
}

/// The frontier's rows are written one at a time: a write waits for the publication in flight.
#[test]
fn law_5_a_write_waits_for_the_publication_in_flight() {
    let mut sim = live();
    sim.remote_write(0, true);
    sim.deliver_all();
    assert!(sim.complete_kind(0, "decrypt", false));
    assert_eq!(sim.in_flight(0), ["publish"]);
    sim.write(0, WriteKind::Normal);
    assert_eq!(sim.in_flight(0), ["publish"], "the write waits");
    assert!(sim.complete_kind(0, "publish", false));
    assert_eq!(sim.in_flight(0), ["encrypt"]);
    sim.quiesce();
    assert_eq!(sim.world.frontier_rev(0), sim.world.tree_rev(0));
}

#[test]
fn law_2_per_document_order() {
    let mut sim = live();
    for _ in 0..4 {
        sim.write(0, WriteKind::Normal);
    }
    // one at a time: only the first has been built
    assert_eq!(sim.in_flight(0), ["encrypt"]);
    for _ in 0..4 {
        assert!(sim.complete_kind(0, "encrypt", false));
        assert!(sim.complete_kind(0, "commit", false));
    }
    // each change was built on the one before it, so they landed in submission order
    let landed = &sim.world.docs[0].changes;
    assert_eq!(landed.len(), 4);
    for pair in landed.windows(2) {
        assert!(pair[1].change.deps().contains(&pair[0].change.hash()));
    }
    assert_eq!(sim.live(0), Some(keys(&["l1", "l2", "l3", "l4"])));
}

#[test]
fn law_3_read_your_writes() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    // the rig remembers the write was acknowledged, and checks that this read sees it
    sim.read(0);
    // and so does a read after the machine is gone and rebuilt
    sim.crash(0);
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", false));
    sim.read(0);
    assert_eq!(sim.live(0), Some(keys(&["l1"])));
}

#[test]
fn law_4_plans_hold_the_document() {
    let mut sim = live();
    sim.plan_prepare_writes(0b01);
    assert_eq!(sim.describe(0).split(' ').nth(1), Some("held"));
    // a write and a remote change arrive while the plan holds the document
    sim.write(0, WriteKind::Normal);
    sim.remote_write(0, true);
    sim.deliver_all();
    // remote content is applied alongside the hold, but no write starts
    assert_eq!(
        sim.in_flight(0),
        ["decrypt"],
        "nothing else starts while held"
    );
    sim.plan_finish(0, true);
    // the held write resumes, after the plan's change
    sim.quiesce();
    assert_eq!(sim.live(0), Some(keys(&["l1", "l2", "r1"])));
}

#[test]
fn law_5_frontier() {
    let mut sim = live();
    // a local write publishes its frontier in its own commit: no publish call
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.world.frontier_rev(0), sim.world.tree_rev(0));
    sim.deliver_all();
    assert!(sim.in_flight(0).is_empty());
    // remote content publishes once applied, and never before
    sim.remote_write(0, true);
    assert_eq!(sim.world.frontier_rev(0), sim.world.tree_rev(0) - 1);
    sim.deliver_all();
    assert_eq!(sim.in_flight(0), ["decrypt"]);
    assert!(sim.complete_kind(0, "decrypt", false));
    assert_eq!(sim.in_flight(0), ["publish"]);
    assert!(sim.complete_kind(0, "publish", false));
    assert_eq!(sim.world.frontier_rev(0), sim.world.tree_rev(0));
    // content that landed between the machine's last look and its own commit is not claimed
    sim.write(0, WriteKind::Normal);
    sim.remote_write(0, true);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    assert!(
        sim.world.frontier_rev(0) < sim.world.tree_rev(0),
        "the commit's frontier row is refused: the tree held content the machine had not applied"
    );
    sim.quiesce();
    assert_eq!(sim.world.frontier_rev(0), sim.world.tree_rev(0));
}

/// A key epoch move with the heads unchanged owes the frontier a new row, stamped with the new
/// epoch (ADR 063 section 4): content that was blocked may decrypt after an access change, and a
/// consumer following the frontier learns of it only from a row that differs. The row keeps its
/// tree revision and its heads; only the epoch moves, and a move delivered twice writes nothing
/// more.
#[test]
fn law_5_an_epoch_move_with_unchanged_heads_publishes_a_frontier_of_the_new_epoch() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    sim.deliver_all();
    assert!(sim.in_flight(0).is_empty());
    let (rev, heads) = (sim.world.frontier_rev(0), sim.world.frontier_heads(0));
    assert_eq!(sim.world.frontier_epoch(0), 0);

    sim.move_epoch(0);
    sim.deliver_all();
    assert_eq!(sim.in_flight(0), ["publish"], "the move owes a row");
    assert!(sim.complete_kind(0, "publish", false));
    assert_eq!(sim.world.frontier_epoch(0), 1);
    assert_eq!(sim.world.frontier_rev(0), rev, "the tree did not move");
    assert_eq!(sim.world.frontier_heads(0), heads, "nor did the heads");
    assert_eq!(sim.world.tree_rev(0), rev);

    // the same move told again is no new epoch: nothing is owed
    sim.deliver_all();
    assert!(sim.in_flight(0).is_empty());
}

/// A document whose tree was never written has no heads: an epoch move (a founding's, or a
/// grant made before the first write) owes its frontier nothing, and starts no hydration for one.
#[test]
fn law_5_an_epoch_move_of_a_document_that_was_never_written_owes_no_frontier() {
    let mut sim = Sim::new(1, None);
    assert_eq!(sim.world.tree_rev(0), 0);
    sim.move_epoch(0);
    sim.deliver_all();
    assert!(!sim.hub(), "no machine is started for an empty tree");
    sim.quiesce();
    assert_eq!(sim.world.frontier_epoch(0), 0);
}

/// A move that lands while the previous epoch's row is being published leaves the row current for
/// the old epoch only: the machine publishes again.
#[test]
fn law_5_an_epoch_that_moves_during_a_publication_is_published_after_it() {
    let mut sim = live();
    sim.remote_write(0, true);
    sim.deliver_all();
    assert!(sim.complete_kind(0, "decrypt", false));
    assert_eq!(sim.in_flight(0), ["publish"]);
    sim.move_epoch(0);
    sim.deliver_all();
    assert!(sim.complete_kind(0, "publish", false));
    assert_eq!(sim.world.frontier_epoch(0), 0);
    assert_eq!(sim.in_flight(0), ["publish"]);
    assert!(sim.complete_kind(0, "publish", false));
    assert_eq!(sim.world.frontier_epoch(0), 1);
    sim.quiesce();
}

/// Found by the simulation: a frontier that was current for what was applied, in a document the
/// tree had moved ahead of, was left current when the live copy was dropped.
#[test]
fn law_5_a_dropped_document_that_was_behind_has_a_stale_frontier() {
    let mut sim = live();
    sim.remote_write(0, true);
    sim.deliver_all();
    assert!(sim.complete_kind(0, "decrypt", false));
    assert_eq!(sim.in_flight(0), ["publish"]);
    // the tree moves on while the frontier is being published
    sim.remote_write(0, true);
    sim.deliver_all();
    assert!(sim.complete_kind(0, "publish", false));
    // access is lost: the in-flight read is cancelled and the live copy dropped
    sim.set_readable(0, false);
    sim.deliver_all();
    assert_eq!(sim.describe(0).split(' ').next(), Some("cold"));
    sim.set_readable(0, true);
    sim.quiesce();
    assert_eq!(sim.world.frontier_rev(0), sim.world.tree_rev(0));
}

/// Found by the Write coordinator's simulation: a commit that finds content in the tree it has
/// not applied raised `known_rev` past it, and a document blocked on keys stayed blocked, with
/// no later feed row to make it ask again.
#[test]
fn law_5_a_commit_that_finds_unapplied_content_fetches_it_even_when_blocked() {
    let mut sim = live();
    // (something readable first: a document that has read nothing parks instead of blocking)
    sim.remote_write(0, true);
    sim.deliver_all();
    assert!(sim.complete_kind(0, "decrypt", false));
    sim.remote_write(0, false);
    sim.deliver_all();
    sim.quiesce();
    assert!(sim.describe(0).contains("blocked"), "{}", sim.describe(0));
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    // another node's change lands before this write's commit, and its feed row is slow
    sim.remote_write(0, true);
    assert!(sim.complete_kind(0, "commit", false));
    sim.deliver_all();
    sim.quiesce();
    // (the new change builds on the one that has no key, so it is not visible either; but the
    // machine has read the tree through it)
    assert_eq!(sim.live(0), Some(keys(&["l1", "r1"])));
    assert!(sim.describe(0).contains("blocked"), "{}", sim.describe(0));
}

#[test]
fn law_6_parked_means_blocked() {
    let mut sim = Sim::new(1, None);
    sim.remote_write(0, false);
    sim.deliver_all();
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert!(sim.describe(0).starts_with("parked"), "{}", sim.describe(0));
    // reads and writes wait while parked
    sim.read(0);
    assert!(sim.in_flight(0).is_empty());
    // the keys arrive: the epoch move makes it try again
    sim.grant_keys(0);
    sim.deliver_all();
    assert_eq!(sim.in_flight(0), ["hydrate"]);
    sim.quiesce();
    assert_eq!(sim.live(0), Some(keys(&["r1"])));
}

/// A document that serves what it can read while it is live (a change that arrived with no key is
/// `blocked`, law 5) serves the same when it is hydrated from the same rows after an eviction or a
/// restart: hydration does not park the whole document on one change it cannot open. Found by
/// the stress: a node read a document, restarted with no peer that could send the missing key,
/// and could no longer read what it had read.
#[test]
fn law_6_a_cold_hydration_serves_what_it_can_read_beside_content_without_a_key() {
    let mut sim = live();
    sim.remote_write(0, true);
    sim.remote_write(0, false);
    sim.deliver_all();
    sim.quiesce();
    assert_eq!(sim.live(0), Some(keys(&["r1"])), "live, it serves r1");
    sim.drop_handle(0, 0);
    sim.quiesce();
    sim.evict(0);
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert!(
        !sim.describe(0).starts_with("parked"),
        "cold, it serves r1 as it did live: {}",
        sim.describe(0)
    );
    assert_eq!(sim.live(0), Some(keys(&["r1"])));
}
/// A restart where every key is present: the cold document serves all of it and is not blocked.
#[test]
fn law_6_a_cold_hydration_with_every_key_serves_everything() {
    let mut sim = live();
    sim.remote_write(0, true);
    sim.remote_write(0, true);
    sim.deliver_all();
    sim.quiesce();
    sim.drop_handle(0, 0);
    sim.quiesce();
    sim.evict(0);
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert!(sim.describe(0).starts_with("live"), "{}", sim.describe(0));
    assert!(!sim.describe(0).contains("blocked"), "{}", sim.describe(0));
    assert_eq!(sim.live(0), Some(keys(&["r1", "r2"])));
}

/// What a cold hydration left blocked opens when its key arrives, as it does on the live path:
/// the epoch move reads again and the document is no longer blocked.
#[test]
fn law_6_a_key_arriving_after_a_cold_hydration_opens_what_it_blocked() {
    let mut sim = live();
    sim.remote_write(0, true);
    sim.remote_write(0, false);
    sim.deliver_all();
    sim.quiesce();
    sim.drop_handle(0, 0);
    sim.quiesce();
    sim.evict(0);
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert!(sim.describe(0).contains("blocked"), "{}", sim.describe(0));
    assert_eq!(sim.live(0), Some(keys(&["r1"])));
    sim.grant_keys(0);
    sim.deliver_all();
    sim.quiesce();
    assert!(!sim.describe(0).contains("blocked"), "{}", sim.describe(0));
    assert_eq!(sim.live(0), Some(keys(&["r1", "r2"])));
}

/// A hydrated document blocked on content it cannot read still follows the retain watermark: the
/// backend's audit reports a change that is no longer admissible, the document is rebuilt from
/// storage, and what it hydrates next leaves the change out and stays blocked on the rest.
#[test]
fn law_6_a_cold_hydrated_blocked_document_is_rebuilt_when_a_change_is_retracted() {
    use automerge::ActorId;
    use automerge::Automerge;
    use automerge::ROOT;
    use automerge::transaction::Transactable;

    use crate::document::Command;
    use crate::document::Config;
    use crate::document::ContentRef;
    use crate::document::Document;
    use crate::document::Materialized;
    use crate::document::Outcome;
    use crate::document::Start;

    let mut author = Automerge::new().with_actor(ActorId::from(vec![9]));
    let mut changes = vec![];
    for key in ["a", "b"] {
        let mut tx = author.transaction();
        tx.put(ROOT, key, 0_i64).expect("the author writes");
        tx.commit();
        changes.push(
            author
                .get_last_local_change()
                .expect("the change just made"),
        );
    }
    let blocked = vec![ContentRef([1; 32])];
    let materialized = |changes: Vec<automerge::Change>| Materialized {
        changes,
        bundles: vec![],
        rev: 1,
        frontier: Default::default(),
        blocked: blocked.clone(),
        withheld: false,
    };

    let mut doc = Document::<()>::new(
        Config::default(),
        Start {
            generation: 1,
            actors: ActorOf::new(|_| ActorId::from(vec![1])),
            readable: true,
            heads: true,
            known_rev: 1,
            epoch: 0,
            frontier_epoch: 0,
            frontier_rev: 0,
        },
    );
    let now = web_time::Instant::now();
    let mut out = vec![];
    doc.opened();
    doc.flush(now, &mut out);
    let [Command::Hydrate { call }] = out[..] else {
        panic!("a handle hydrates: {out:?}");
    };
    doc.hydrated(call, Outcome::Done(materialized(changes.clone())));
    out.clear();
    doc.flush(now, &mut out);
    let [Command::Notify { heads, .. }] = &out[..] else {
        panic!("it serves what it read: {out:?}");
    };
    assert_eq!(heads, &[changes[1].hash()]);
    assert_eq!(doc.missing(), &blocked[..], "and is blocked on the rest");

    // a keyhive move makes the machine ask the backend whether what it applied still stands, and
    // the audit finds the second change ruled out by a revocation that arrived
    doc.epoch_moved(true, 0);
    out.clear();
    doc.flush(now, &mut out);
    let audit = out
        .iter()
        .find_map(|command| match command {
            Command::Audit { call } => Some(*call),
            _ => None,
        })
        .unwrap_or_else(|| panic!("a keyhive move asks for an audit: {out:?}"));
    for command in &out {
        if let Command::Decrypt { call, .. } = command {
            doc.decrypted(*call, Outcome::Cancelled);
        }
    }
    doc.audited(audit, Outcome::Done(true));
    out.clear();
    doc.flush(now, &mut out);
    let [Command::Hydrate { call }] = out[..] else {
        panic!("a retraction rebuilds from storage: {out:?}");
    };
    doc.hydrated(call, Outcome::Done(materialized(changes[..1].to_vec())));
    out.clear();
    doc.flush(now, &mut out);
    let [Command::Notify { heads, .. }] = &out[..] else {
        panic!("the rebuilt document is told: {out:?}");
    };
    assert_eq!(heads, &[changes[0].hash()], "the retracted change is gone");
    assert_eq!(doc.missing(), &blocked[..]);

    // blocked, it is not asked about a checkpoint (the `Notify` above was all it issued); it is
    // once the keys arrive and it has read everything
    doc.tree_changed(2);
    out.clear();
    doc.flush(now, &mut out);
    let Some(Command::Decrypt { call, .. }) = out
        .iter()
        .find(|command| matches!(command, Command::Decrypt { .. }))
    else {
        panic!("a tree change reads again: {out:?}");
    };
    assert!(
        !out.iter()
            .any(|command| matches!(command, Command::Cover { .. })),
        "no cover while blocked: {out:?}"
    );
    let mut unblocked = materialized(changes.clone());
    unblocked.rev = 2;
    unblocked.blocked = vec![];
    doc.decrypted(*call, Outcome::Done(unblocked));
    out.clear();
    doc.flush(now, &mut out);
    assert!(
        out.iter()
            .any(|command| matches!(command, Command::Cover { .. })),
        "unblocked, it is asked: {out:?}"
    );
}

/// A hydration and a live read that are given the same answer end in the same phase: a document
/// that read nothing and lacks a key parks (an empty, writable live document could fork the
/// history), one that read something is live and blocked on the rest, and one that read it all is
/// live. A parked document then wakes on a learned key (a tree change or an epoch move) the same
/// way along both paths.
#[test]
fn law_6_a_hydration_and_a_live_read_of_the_same_answer_agree_on_the_phase() {
    use automerge::ActorId;
    use automerge::Automerge;
    use automerge::ROOT;
    use automerge::transaction::Transactable;

    use crate::document::Command;
    use crate::document::Config;
    use crate::document::ContentRef;
    use crate::document::Document;
    use crate::document::Materialized;
    use crate::document::Outcome;
    use crate::document::Phase;
    use crate::document::Remote;
    use crate::document::Start;

    #[derive(Debug, PartialEq)]
    enum Kind {
        Parked,
        Blocked,
        Ready,
    }
    fn kind(doc: &Document<()>) -> Kind {
        match &doc.phase {
            Phase::Parked { .. } => Kind::Parked,
            Phase::Live(live) if matches!(live.remote, Remote::Blocked { .. }) => Kind::Blocked,
            Phase::Live(_) => Kind::Ready,
            other => panic!(
                "not settled: {}",
                std::mem::discriminant(other).eq(&std::mem::discriminant(&Phase::Cold))
            ),
        }
    }

    let mut author = Automerge::new().with_actor(ActorId::from(vec![9]));
    let mut tx = author.transaction();
    tx.put(ROOT, "a", 0_i64).expect("the author writes");
    tx.commit();
    let change = author
        .get_last_local_change()
        .expect("the change just made");
    let blocked = vec![ContentRef([1; 32])];
    let answer = |readable: bool, lacking: bool, rev| Materialized {
        changes: if readable {
            vec![change.clone()]
        } else {
            vec![]
        },
        bundles: vec![],
        rev,
        frontier: Default::default(),
        blocked: if lacking { blocked.clone() } else { vec![] },
        withheld: false,
    };
    let now = web_time::Instant::now();
    let start = || {
        Document::<()>::new(
            Config::default(),
            Start {
                generation: 1,
                actors: ActorOf::new(|_| ActorId::from(vec![1])),
                readable: true,
                heads: true,
                epoch: 0,
                frontier_epoch: 0,
                known_rev: 1,
                frontier_rev: 0,
            },
        )
    };
    // a document hydrated from `found`
    let hydrated = |found: Materialized| {
        let mut doc = start();
        let mut out = vec![];
        doc.opened();
        doc.flush(now, &mut out);
        let [Command::Hydrate { call }] = out[..] else {
            panic!("a handle hydrates: {out:?}");
        };
        doc.hydrated(call, Outcome::Done(found));
        doc
    };
    // an empty live document (hydrated from an empty tree) that then reads `found` live
    let read_live = |found: Materialized| {
        let mut doc = hydrated(answer(false, false, 1));
        let mut out = vec![];
        doc.tree_changed(2);
        doc.flush(now, &mut out);
        let Some(Command::Decrypt { call, .. }) = out
            .iter()
            .find(|command| matches!(command, Command::Decrypt { .. }))
        else {
            panic!("a tree change reads again: {out:?}");
        };
        doc.decrypted(*call, Outcome::Done(found));
        doc
    };

    for (readable, lacking, expected) in [
        (false, true, Kind::Parked),
        (true, true, Kind::Blocked),
        (true, false, Kind::Ready),
    ] {
        let from_hydration = hydrated(answer(readable, lacking, 1));
        let from_live_read = read_live(answer(readable, lacking, 2));
        assert_eq!(
            kind(&from_hydration),
            expected,
            "hydrated, readable={readable} lacking={lacking}"
        );
        assert_eq!(
            kind(&from_live_read),
            expected,
            "live, readable={readable} lacking={lacking}"
        );
        if expected != Kind::Ready {
            assert_eq!(from_hydration.missing(), &blocked[..]);
            assert_eq!(from_live_read.missing(), &blocked[..]);
        }
    }

    // a parked document wakes on a learned key along both paths: new content (a tree change) or
    // a keyhive epoch move reads it again
    for from_live in [false, true] {
        for by_epoch in [false, true] {
            let mut doc = if from_live {
                read_live(answer(false, true, 2))
            } else {
                hydrated(answer(false, true, 1))
            };
            assert_eq!(kind(&doc), Kind::Parked);
            if by_epoch {
                doc.epoch_moved(true, 0);
            } else {
                doc.tree_changed(9);
            }
            let mut out = vec![];
            doc.flush(now, &mut out);
            assert!(
                matches!(out[..], [Command::Hydrate { .. }]),
                "live={from_live} epoch={by_epoch}: asked again, not parked: {out:?}"
            );
        }
    }
}

/// Content that arrives can carry the key of what a document is parked on (a write's envelope
/// lists its predecessors' keys), with no epoch move to say so: the tree change wakes it.
#[test]
fn law_6_a_tree_change_wakes_a_parked_document() {
    let mut sim = Sim::new(1, None);
    sim.remote_write(0, false);
    sim.deliver_all();
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert!(sim.describe(0).starts_with("parked"), "{}", sim.describe(0));
    // a change arrives whose envelope carries the keys of the ones before it: the world holds
    // them now, and only the feed row says anything happened (no epoch moves)
    sim.world.grant_keys(0);
    sim.remote_write(0, true);
    sim.deliver_all();
    assert_eq!(
        sim.in_flight(0),
        ["hydrate"],
        "read again, not left parked: {}",
        sim.describe(0)
    );
    sim.quiesce();
    assert_eq!(sim.live(0), Some(keys(&["r1", "r2"])));
}

/// The same when the tree moves while the hydration that would park is in flight: it answers
/// `blocked` for the revision it read, which is older than the one the machine has been told of.
#[test]
fn law_6_a_hydration_blocked_at_a_revision_older_than_the_tree_reads_again() {
    use crate::document::Command;
    use crate::document::Config;
    use crate::document::ContentRef;
    use crate::document::Document;
    use crate::document::Materialized;
    use crate::document::Outcome;
    use crate::document::Start;

    let mut doc = Document::<()>::new(
        Config::default(),
        Start {
            generation: 1,
            actors: ActorOf::new(|_| automerge::ActorId::from(vec![1])),
            readable: true,
            heads: true,
            epoch: 0,
            frontier_epoch: 0,
            known_rev: 1,
            frontier_rev: 0,
        },
    );
    let now = web_time::Instant::now();
    let mut out = vec![];
    doc.flush(now, &mut out);
    let [Command::Hydrate { call }] = out[..] else {
        panic!("a document behind the tree hydrates: {out:?}");
    };
    // the feed reports a later revision while the read is out
    doc.tree_changed(2);
    out.clear();
    doc.flush(now, &mut out);
    assert!(
        out.is_empty(),
        "the hydration in flight is left alone: {out:?}"
    );
    doc.hydrated(
        call,
        Outcome::Done(Materialized {
            changes: vec![],
            bundles: vec![],
            rev: 1,
            frontier: Default::default(),
            blocked: vec![ContentRef([1; 32])],
            withheld: false,
        }),
    );
    doc.flush(now, &mut out);
    assert!(
        matches!(out[..], [Command::Hydrate { .. }]),
        "asked again, not parked: {out:?}"
    );
}

/// A read that waits on a parked document is the read of a handle, and a handle that is dropped
/// has nobody left to answer (its caller gave up, which is how a handle gets dropped while a
/// read waits). The read is let go with the handle: kept, it would make the parked document
/// unevictable until some key arrived, and a draining hub waits for that for good.
#[test]
fn law_7_a_read_waiting_on_a_parked_document_does_not_outlive_its_handle() {
    let mut sim = Sim::new(1, None);
    sim.remote_write(0, false);
    sim.deliver_all();
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert!(sim.describe(0).starts_with("parked"), "{}", sim.describe(0));
    sim.read(0);
    assert_eq!(sim.unanswered(), 1, "the read waits for keys");
    sim.drop_handle(0, 0);
    assert_eq!(
        sim.unanswered(),
        0,
        "the read of a dropped handle is refused (the rig checks it is StaleHandle)"
    );
    assert!(sim.evictable(0), "{}", sim.describe(0));
}

#[test]
fn law_7_eviction() {
    let mut sim = Sim::new(1, None);
    sim.open(0);
    assert!(!sim.evictable(0), "a handle");
    sim.drop_handle(0, 0);
    assert!(!sim.evictable(0), "hydrating");
    assert!(sim.complete_kind(0, "hydrate", false));
    assert!(!sim.evictable(0), "a checkpoint is being asked (law 15)");
    assert!(sim.complete_kind(0, "cover", false));
    assert!(sim.evictable(0));
    sim.interest(0, true);
    assert!(!sim.evictable(0), "an interest");
    sim.interest(0, false);
    sim.write(0, WriteKind::Normal);
    sim.drop_handle(0, 0);
    assert!(!sim.evictable(0), "a write in flight");
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    sim.deliver_all();
    assert!(
        !sim.evictable(0),
        "the write's revision is asked about (law 15)"
    );
    assert!(sim.complete_kind(0, "cover", false));
    assert!(sim.evictable(0));
    // evicting loses nothing: a new machine finds the write
    sim.evict(0);
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.live(0), Some(keys(&["l1"])));
    // a document with remote content to catch up is not evictable
    sim.drop_handle(0, 0);
    sim.remote_write(0, true);
    sim.deliver_all();
    assert!(!sim.evictable(0), "behind");
}

#[test]
fn law_8_unreadable_documents_are_never_hydrated() {
    let mut sim = Sim::new(1, None);
    sim.set_readable(0, false);
    sim.deliver_all();
    sim.open(0);
    sim.read(0);
    assert!(sim.in_flight(0).is_empty(), "no hydration");
    // told it is unreadable, the machine refuses what waits, and hydrates when it is told
    // otherwise
    sim.set_readable(0, true);
    sim.deliver_all();
    assert_eq!(sim.in_flight(0), ["hydrate"]);
    // losing access while hydrating cancels the read
    sim.set_readable(0, false);
    sim.deliver_all();
    sim.quiesce();
    assert_eq!(sim.describe(0).split(' ').next(), Some("cold"));
}

#[test]
fn a_failed_call_backs_off_and_retries() {
    let mut sim = Sim::new(1, None);
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", true));
    assert!(sim.in_flight(0).is_empty(), "waiting out the backoff");
    sim.tick();
    assert_eq!(sim.in_flight(0), ["hydrate"]);
}

#[test]
fn a_stale_handle_is_refused() {
    let mut sim = live();
    sim.drop_handle(0, 0);
    // (a checkpoint question in flight keeps the machine from being evictable: law 15)
    assert!(sim.complete_kind(0, "cover", false));
    sim.evict(0);
    sim.open(0);
    // the rig checks that the reply is `StaleHandle` and that nothing was written
    sim.write(0, WriteKind::Stale);
    sim.write(0, WriteKind::Bad);
    sim.quiesce();
}

/// A membership change lands between the encryption and the commit: the commit writes nothing,
/// the same change is encrypted again under the new epoch, and committed.
#[test]
fn law_7_a_stale_commit_applies_nothing_and_the_change_is_encrypted_again() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    sim.read(0);
    sim.move_epoch(0);
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.world.visible(0), keys(&[]), "nothing landed");
    assert_eq!(sim.in_flight(0), ["encrypt"], "only the encryption repeats");
    assert_eq!(sim.unanswered(), 2, "the write and the read still wait");
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.world.visible(0), keys(&["l1"]));
    assert_eq!(sim.unanswered(), 0);
}

#[test]
fn a_write_whose_epoch_keeps_moving_is_answered_stale() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    // the default limit is three repeats: the fourth stale commit is answered
    for _ in 0..4 {
        assert!(sim.complete_kind(0, "encrypt", false));
        sim.move_epoch(0);
        assert!(sim.complete_kind(0, "commit", false));
    }
    assert_eq!(
        sim.unanswered(),
        0,
        "answered, with Rejected::Stale (the rig checks it)"
    );
    assert_eq!(sim.world.visible(0), keys(&[]));
    // the change was forgotten: a new document, and no new actor (nothing could have landed)
    assert_eq!(sim.in_flight(0), ["hydrate"]);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.live(0), Some(keys(&[])));
}

/// A hydration after a park is a document appearing under handles that were open all along:
/// they are told, though no live document ever notified of the content (law 9).
#[test]
fn law_9_a_hydration_after_a_park_tells_the_handles() {
    let mut sim = Sim::new(1, None);
    sim.remote_write(0, false);
    sim.deliver_all();
    sim.open(0);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert!(sim.describe(0).starts_with("parked"), "{}", sim.describe(0));
    assert_eq!(sim.notices(0), 0);
    sim.grant_keys(0);
    sim.deliver_all();
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.live(0), Some(keys(&["r1"])));
    assert_eq!(sim.notices(0), 1, "the heads moved from nothing");
    assert!(sim.told_the_heads(0));
}

/// A hydration nobody holds a handle for tells nobody, and one that ends on the heads the
/// handles were last told has nothing to say (law 9).
#[test]
fn law_9_a_hydration_that_moved_nothing_or_that_nobody_holds_is_quiet() {
    // only an interest: no handle to tell
    let mut sim = Sim::new(1, None);
    sim.remote_write(0, true);
    sim.deliver_all();
    sim.interest(0, true);
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.live(0), Some(keys(&["r1"])));
    assert_eq!(sim.notices(0), 0);

    // a failed write is forgotten and the document hydrated again, to the heads it had
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.notices(0), 1, "the write's own");
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", true));
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.notices(0), 1, "the same heads as were told");
    assert!(sim.told_the_heads(0));
}

/// A remote change applied while a write is in flight is not announced, and survives the
/// write's failure: the hydration that replaces the document announces it (law 9).
#[test]
fn law_9_a_failed_write_that_hid_a_remote_change_announces_it_on_hydration() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    sim.remote_write(0, true);
    sim.deliver_all();
    assert!(sim.complete_kind(0, "decrypt", false));
    assert_eq!(sim.notices(0), 0, "quiet while the write is in flight");
    assert!(sim.complete_kind(0, "encrypt", true));
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(sim.notices(0), 1);
    assert!(sim.told_the_heads(0));
}

/// The keys arrive while a decryption that began without them is in flight, and it answers
/// `blocked`: the epoch move it overlapped must not be lost (law 6).
#[test]
fn law_6_keys_that_arrive_during_a_decryption_wake_the_document() {
    let mut sim = live();
    sim.keys_read_at_start = Some(true);
    sim.remote_write(0, false);
    sim.deliver_all();
    assert_eq!(sim.in_flight(0), ["decrypt"]);
    // the keys arrive and the machine hears of it, while that decryption is out
    sim.grant_keys(0);
    sim.deliver_all();
    // the decryption read under the old keys: it answers blocked
    assert!(sim.complete_kind(0, "decrypt", false));
    assert_eq!(
        sim.in_flight(0),
        ["decrypt"],
        "asked again, not left blocked: {}",
        sim.describe(0)
    );
    sim.quiesce();
    assert_eq!(sim.live(0), Some(keys(&["r1"])));
    assert!(sim.told_the_heads(0));
}

/// The same for a hydration, which would park with nothing left to wake it (law 6).
#[test]
fn law_6_keys_that_arrive_during_a_hydration_wake_the_document() {
    let mut sim = Sim::new(1, None);
    sim.keys_read_at_start = Some(true);
    sim.remote_write(0, false);
    sim.deliver_all();
    sim.open(0);
    assert_eq!(sim.in_flight(0), ["hydrate"]);
    sim.grant_keys(0);
    sim.deliver_all();
    assert!(sim.complete_kind(0, "hydrate", false));
    assert_eq!(
        sim.in_flight(0),
        ["hydrate"],
        "asked again, not parked: {}",
        sim.describe(0)
    );
    sim.quiesce();
    assert_eq!(sim.live(0), Some(keys(&["r1"])));
    assert!(sim.told_the_heads(0));
}

/// A write at heads that the live document does not hold is refused, nothing is made, and the
/// pipeline is free for the next write.
#[test]
fn law_10_a_write_at_heads_the_document_does_not_hold_is_refused() {
    let mut sim = live();
    sim.write(0, WriteKind::AtUnheldHeads);
    // answered at once: no encryption, no commit, no actor to replace (the rig checks that the
    // reply is `UnknownHeads`)
    assert_eq!(sim.unanswered(), 0);
    assert!(sim.in_flight(0).is_empty());
    assert_eq!(sim.live(0), Some(keys(&[])));
    sim.write(0, WriteKind::Normal);
    sim.quiesce();
    assert_eq!(sim.world.visible(0), keys(&["l2"]));
}

/// A write on the empty history is a branch: it lands beside what the document holds, and both
/// are visible.
#[test]
fn law_10_a_write_at_heads_is_built_on_them_and_lands_beside_what_came_after() {
    let mut sim = live();
    sim.write(0, WriteKind::Normal);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    sim.write(0, WriteKind::AtOrigin);
    assert!(sim.complete_kind(0, "encrypt", false));
    assert!(sim.complete_kind(0, "commit", false));
    assert_eq!(sim.unanswered(), 0);
    assert_eq!(sim.live(0), Some(keys(&["l1", "l2"])));
    assert_eq!(sim.world.visible(0), keys(&["l1", "l2"]));
    sim.quiesce();
}

/// The heads scope ([`crate::scope`]), at the machine. Out of it a document owes no frontier: it
/// is not hydrated for one (law 1 of the scope), and one that runs for a handle or an interest
/// publishes none (law 2), though its tree is ahead of its frontier. Back in, it catches up as
/// any stale document does (law 3).
#[test]
fn a_document_out_of_the_heads_scope_is_not_hydrated_for_its_heads_and_publishes_none() {
    use crate::document::Command;
    use crate::document::Config;
    use crate::document::Document;
    use crate::document::Materialized;
    use crate::document::Outcome;
    use crate::document::Start;

    let mut doc = Document::<()>::new(
        Config::default(),
        Start {
            generation: 1,
            actors: ActorOf::new(|_| automerge::ActorId::from(vec![1])),
            readable: true,
            epoch: 0,
            frontier_epoch: 0,
            heads: false,
            known_rev: 1,
            frontier_rev: 0,
        },
    );
    let now = web_time::Instant::now();
    let mut out = vec![];
    doc.flush(now, &mut out);
    assert!(
        out.is_empty(),
        "nothing hydrates a document for heads it does not owe: {out:?}"
    );
    assert!(!doc.catching_up(), "it owes the Hub no catch-up");

    // somebody holds it: it hydrates for them, and is still not published
    doc.interest_acquired();
    doc.flush(now, &mut out);
    let [Command::Hydrate { call }] = out[..] else {
        panic!("an interest hydrates it: {out:?}");
    };
    doc.hydrated(
        call,
        Outcome::Done(Materialized {
            changes: vec![],
            bundles: vec![],
            rev: 1,
            frontier: Default::default(),
            blocked: vec![],
            withheld: false,
        }),
    );
    out.clear();
    doc.flush(now, &mut out);
    assert!(
        !out.iter()
            .any(|command| matches!(command, Command::PublishFrontier { .. })),
        "a document out of the scope publishes no frontier: {out:?}"
    );
    assert!(!doc.catching_up());

    // the scope takes it in: it catches up and publishes
    doc.heads_moved(true);
    assert!(doc.catching_up());
    out.clear();
    doc.flush(now, &mut out);
    assert!(
        out.iter()
            .any(|command| matches!(command, Command::PublishFrontier { .. })),
        "a document in the scope publishes its stale frontier: {out:?}"
    );
}

/// The checkpoint trigger (law 15), at the machine: what makes the question worth asking, and
/// what does not.
mod checkpoint_trigger {
    use big_automata_rpc_core::Rev;

    use crate::document::CallId;
    use crate::document::Command;
    use crate::document::Config;
    use crate::document::Document;
    use crate::document::Materialized;
    use crate::document::Outcome;
    use crate::document::Start;

    fn start(heads: bool, rev: Rev) -> Document<()> {
        let mut doc = Document::<()>::new(
            Config::default(),
            Start {
                generation: 1,
                actors: crate::document::ActorOf::new(|_| automerge::ActorId::from(vec![1])),
                epoch: 0,
                frontier_epoch: 0,
                readable: true,
                heads,
                known_rev: rev,
                frontier_rev: rev,
            },
        );
        doc.interest_acquired();
        doc
    }

    fn found(rev: Rev) -> Outcome<Materialized> {
        Outcome::Done(Materialized {
            changes: vec![],
            bundles: vec![],
            rev,
            frontier: crate::executor::Frontier {
                rev,
                ..Default::default()
            },
            blocked: vec![],
            withheld: false,
        })
    }

    fn flush(doc: &mut Document<()>) -> Vec<Command<()>> {
        let mut out = vec![];
        doc.flush(web_time::Instant::now(), &mut out);
        out
    }

    /// The call of the one `Cover` among `out`, if any.
    fn cover(out: &[Command<()>]) -> Option<CallId> {
        let mut calls = out.iter().filter_map(|command| match command {
            Command::Cover { call } => Some(*call),
            _ => None,
        });
        let call = calls.next();
        assert!(calls.next().is_none(), "one question at a time: {out:?}");
        call
    }

    /// An audit can retract a stored change after its frontier was published. A cold
    /// read then sees the same revision and epoch but a different set of visible heads.
    #[test]
    fn law_5_hydration_repairs_a_frontier_with_stale_heads_at_the_same_revision_and_epoch() {
        for stale in [false, true] {
            let mut doc = start(true, 1);
            let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
                panic!("an interest hydrates it");
            };
            let Outcome::Done(mut read) = found(1) else {
                unreachable!();
            };
            read.withheld = true;
            if stale {
                read.frontier.heads.push(automerge::ChangeHash([7; 32]));
            }
            doc.hydrated(call, Outcome::Done(read));
            let out = flush(&mut doc);
            assert_eq!(
                out.iter().any(|command| matches!(command,
                    Command::PublishFrontier { heads, rev: 1, epoch: 0, .. } if heads.is_empty()
                )),
                stale,
                "publish exactly when the stored heads differ: {out:?}"
            );
        }
    }

    /// A document hydrated at `rev` and asked about it, the question answered.
    fn asked(heads: bool, rev: Rev) -> Document<()> {
        let mut doc = start(heads, rev);
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("an interest hydrates it");
        };
        doc.hydrated(call, found(rev));
        let call = cover(&flush(&mut doc)).expect("a live document is asked about once");
        doc.covered(call, Outcome::Done(()));
        assert!(
            cover(&flush(&mut doc)).is_none(),
            "answered, it is not asked again"
        );
        doc
    }

    /// A live, readable, in-scope document is asked once per revision it applied, and not again
    /// for the same one (a reader that cannot write the checkpoint costs one question, not a
    /// stream of them).
    #[test]
    fn a_checkpoint_is_asked_once_per_applied_revision() {
        let mut doc = asked(true, 1);
        // the tree moves on: the machine reads it, and is asked again about what it applied
        doc.tree_changed(2);
        let out = flush(&mut doc);
        let [Command::Decrypt { call, .. }] = out[..] else {
            panic!("a tree that moved is read: {out:?}");
        };
        assert!(cover(&out).is_none(), "not while it is behind");
        doc.decrypted(call, found(2));
        let call = cover(&flush(&mut doc)).expect("the new revision is asked about");
        doc.covered(call, Outcome::Done(()));
        // a repeated or older feed row changes nothing
        doc.tree_changed(2);
        doc.tree_changed(1);
        assert!(cover(&flush(&mut doc)).is_none());
    }

    /// An epoch move changes the rule's answer with no commit to show for it (a member added
    /// beside a head), so it is asked again about the same revision.
    #[test]
    fn an_epoch_move_asks_again_about_the_same_revision() {
        let mut doc = asked(true, 1);
        doc.epoch_moved(true, 0);
        let out = flush(&mut doc);
        assert!(
            cover(&out).is_some(),
            "a membership change reopens the question: {out:?}"
        );
    }

    /// Not while the document is behind the tree or waiting on keys (a checkpoint cannot supply
    /// them), nor unreadable.
    #[test]
    fn a_checkpoint_is_not_asked_while_blocked_or_unreadable() {
        let mut doc = start(true, 1);
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("an interest hydrates it");
        };
        // hydrated on content with no key yet: parked, nothing to cover
        doc.hydrated(
            call,
            Outcome::Done(Materialized {
                blocked: vec![crate::document::ContentRef([7; 32])],
                ..match found(1) {
                    Outcome::Done(found) => found,
                    _ => unreachable!(),
                }
            }),
        );
        let out = flush(&mut doc);
        assert!(
            cover(&out).is_none(),
            "a parked document asks nothing: {out:?}"
        );

        // keys arrive: it hydrates, and is asked
        doc.epoch_moved(true, 0);
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("the epoch move reads again");
        };
        doc.hydrated(call, found(1));
        let call = cover(&flush(&mut doc)).expect("readable and up to date");
        doc.covered(call, Outcome::Done(()));

        // access lost: no question, whatever moves
        doc.epoch_moved(false, 0);
        doc.tree_changed(2);
        assert!(
            cover(&flush(&mut doc)).is_none(),
            "an unreadable document is not asked"
        );
    }

    /// Out of the heads scope a document is never asked about, however much it applies; the
    /// scope taking it in asks it.
    #[test]
    fn an_out_of_scope_document_is_never_checkpointed() {
        let mut doc = start(false, 1);
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("an interest hydrates it");
        };
        doc.hydrated(call, found(1));
        assert!(
            cover(&flush(&mut doc)).is_none(),
            "out of scope after a hydration"
        );
        doc.tree_changed(2);
        let out = flush(&mut doc);
        let [Command::Decrypt { call, .. }] = out[..] else {
            panic!("a tree that moved is read: {out:?}");
        };
        doc.decrypted(call, found(2));
        doc.epoch_moved(true, 0);
        let out = flush(&mut doc);
        assert!(
            cover(&out).is_none(),
            "out of scope after a read and an epoch move: {out:?}"
        );
        // (the move is audited, which has nothing to do with the scope)
        let call = audit(&out).expect("a live document audits a keyhive move");
        doc.audited(call, Outcome::Done(false));
        assert!(!doc.evictable(), "(held by its interest)");
        doc.interest_released();
        assert!(
            doc.evictable(),
            "nothing is owed for a checkpoint out of the scope"
        );

        // the scope takes it in
        doc.heads_moved(true);
        let out = flush(&mut doc);
        assert!(cover(&out).is_some(), "in the scope it is asked: {out:?}");
    }

    /// A question in flight keeps the machine from being evictable (an eviction would drop the
    /// driver with a checkpoint half written), and a cancelled one is asked again.
    #[test]
    fn a_question_in_flight_is_not_evictable_and_a_cancelled_one_is_asked_again() {
        let mut doc = start(true, 1);
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("an interest hydrates it");
        };
        doc.hydrated(call, found(1));
        doc.interest_released();
        let call = cover(&flush(&mut doc)).expect("asked");
        assert!(!doc.evictable(), "a checkpoint is being asked");
        doc.covered(call, Outcome::Cancelled);
        assert!(!doc.evictable(), "a cancelled question is still owed");
        let call = cover(&flush(&mut doc)).expect("asked again");
        doc.covered(call, Outcome::Failed);
        assert!(
            cover(&flush(&mut doc)).is_none(),
            "a failed question waits for the tree or the epoch to move"
        );
        assert!(doc.evictable());
    }

    /// The call of the one `Audit` among `out`, if any.
    fn audit(out: &[Command<()>]) -> Option<CallId> {
        let mut calls = out.iter().filter_map(|command| match command {
            Command::Audit { call } => Some(*call),
            _ => None,
        });
        let call = calls.next();
        assert!(calls.next().is_none(), "one audit at a time: {out:?}");
        call
    }

    /// Law 16: a keyhive move makes the machine ask whether what it applied still stands, once
    /// per move, of a live document only (a cold one applied nothing, and what it hydrates next
    /// is judged afresh), and never for a move that left the document unreadable.
    #[test]
    fn an_audit_is_asked_once_per_keyhive_move_of_a_live_document() {
        let mut doc = start(true, 1);
        doc.epoch_moved(true, 0);
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("an interest hydrates it");
        };
        doc.hydrated(call, found(1));
        // the move was seen before the document was live: it is asked once it is
        let out = flush(&mut doc);
        let call = audit(&out).expect("a live document is asked about the move it saw");
        doc.audited(call, Outcome::Done(false));
        let call = cover(&out).expect("its checkpoint question is its own");
        doc.covered(call, Outcome::Done(()));
        assert!(
            audit(&flush(&mut doc)).is_none(),
            "answered, not asked again"
        );

        doc.epoch_moved(true, 0);
        let out = flush(&mut doc);
        let call = audit(&out).expect("each move is asked about");
        doc.audited(call, Outcome::Done(false));
        let out = flush(&mut doc);
        assert!(
            !out.iter()
                .any(|command| matches!(command, Command::Hydrate { .. })),
            "a clean audit rebuilds nothing: {out:?}"
        );

        doc.epoch_moved(false, 0);
        assert!(
            audit(&flush(&mut doc)).is_none(),
            "an unreadable move asks nothing"
        );
    }

    /// A retraction must not take its comparison snapshot before an outstanding
    /// publication lands: the old row and rebuilt heads would agree, yet the new
    /// row would name the change that was just retracted.
    #[test]
    fn law_5_retraction_orders_hydration_after_publication() {
        use automerge::transaction::Transactable;

        let mut author = automerge::Automerge::new();
        let mut tx = author.transaction();
        tx.put(automerge::ROOT, "later", true).unwrap();
        tx.commit();
        let mut doc = start(true, 1);
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("an interest hydrates it");
        };
        let Outcome::Done(mut read) = found(1) else {
            unreachable!()
        };
        read.changes.push(author.get_last_local_change().unwrap());
        doc.hydrated(call, Outcome::Done(read));
        doc.epoch_moved(true, 0);
        let out = flush(&mut doc);
        let publish = out
            .iter()
            .find_map(|command| match command {
                Command::PublishFrontier { call, heads, .. } if *heads == author.get_heads() => {
                    Some(*call)
                }
                _ => None,
            })
            .expect("publishing the newly visible change");
        doc.covered(cover(&out).unwrap(), Outcome::Done(()));
        doc.audited(audit(&out).unwrap(), Outcome::Done(true));
        assert!(
            flush(&mut doc).is_empty(),
            "the old row is not a safe snapshot"
        );
        doc.published(publish, Outcome::Done(()));
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("rebuild once the row has landed");
        };
        let Outcome::Done(mut read) = found(1) else {
            unreachable!()
        };
        read.frontier.heads = author.get_heads();
        read.withheld = true;
        doc.hydrated(call, Outcome::Done(read));
        assert!(matches!(&flush(&mut doc)[..],
            [Command::PublishFrontier { heads, rev: 1, epoch: 0, .. }] if heads.is_empty()));
    }

    #[test]
    fn law_16_retraction_is_owed_without_interest_even_after_cancelled_hydration() {
        let mut doc = asked(true, 1);
        doc.epoch_moved(true, 0);
        let out = flush(&mut doc);
        doc.covered(cover(&out).unwrap(), Outcome::Done(()));
        doc.interest_released();
        doc.audited(audit(&out).unwrap(), Outcome::Done(true));
        assert!(!doc.evictable(), "an audit found a retraction");
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("the frontier needs checking even without a reader");
        };
        doc.hydrated(call, Outcome::Cancelled);
        assert!(!doc.evictable());
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("cancellation did not check the frontier");
        };
        doc.hydrated(call, found(1));
        assert!(flush(&mut doc).is_empty(), "matching heads need no write");
        assert!(doc.evictable());
    }

    /// An audit that found a change ruled out makes the live document hydrate again from storage;
    /// one in flight (or due) keeps the machine from being evictable, a cancelled one is asked
    /// again, and an answer for a call the machine does not hold changes nothing.
    #[test]
    fn a_retraction_rebuilds_from_storage_and_a_question_in_flight_is_not_evictable() {
        let mut doc = asked(true, 1);
        doc.interest_released();
        doc.epoch_moved(true, 0);
        assert!(!doc.evictable(), "an audit is due");
        let call = audit(&flush(&mut doc)).expect("asked");
        assert!(!doc.evictable(), "an audit is out");
        doc.audited(call, Outcome::Cancelled);
        assert!(!doc.evictable(), "a cancelled audit is still owed");
        let call = audit(&flush(&mut doc)).expect("asked again");
        doc.interest_acquired();
        doc.audited(call + 1, Outcome::Done(true));
        assert!(
            !flush(&mut doc)
                .iter()
                .any(|command| matches!(command, Command::Hydrate { .. })),
            "an answer for another call is ignored"
        );
        doc.audited(call, Outcome::Done(true));
        let [Command::Hydrate { call }] = flush(&mut doc)[..] else {
            panic!("a retraction rebuilds from storage");
        };
        doc.hydrated(call, found(1));
        assert!(
            audit(&flush(&mut doc)).is_none(),
            "what it hydrated is judged afresh: no further question"
        );
    }
}
