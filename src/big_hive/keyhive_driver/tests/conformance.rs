//! The [`Cipher`] contract, run against both implementations: the strict fake the machines' tests
//! use ([`FakeCipher`]) and the real one (the keyhive driver's `Handle`). The same script goes
//! to each, and what each answers (refusals included) is compared. A fake that is laxer than
//! the real thing is how two bugs once passed every machine test and failed only on keyhive (a
//! burst of changes whose predecessor key was not stored yet, and bytes concatenated where one
//! change was expected), so this is the seam's own test: a disagreement is a fake that does not
//! hold the caller to what keyhive does, or a contract the real one has and the fake does not
//! know.
//!
//! A script is a sequence of [`Op`]s over a pool of automerge changes made on a few authors'
//! documents (so a change's dependencies are what automerge says, as they are in production).
//! The runner keeps the bookkeeping a Document would: it settles a preparation only once, and
//! applies one only after its commit landed. Those two are the contract's caller-side rules,
//! which the fake panics on (the named tests below show it) and the real one does not detect, so
//! a generated script never breaks them. Everything else is generated freely: a change whose
//! dependencies were never prepared, a preparation that is never committed, a membership change
//! between a preparation and its commit.

mod foreign;

use automerge::transaction::Transactable;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::membered::id::MemberedId;
use keyline::power::Power;
use proptest::prelude::*;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::Database;

use super::keys::executor;
use super::keys::joined;
use super::keys::plan;
use super::world::DOC;
use super::world::Mine;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::cipher::Cipher;
use crate::cipher::Kind;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Prepared;
use crate::cipher::Refused;
use crate::cipher::Sealed;
use crate::executor::Verdict;
use crate::executor::suite::Doc;
use crate::executor::suite::Rig;
use crate::executor::suite::fixture_individual;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Membership;
use crate::tests::FakeCipher;

/// What a script can do to a [`Subject`].
#[derive(Debug, Clone)]
enum Op {
    /// Author `author` makes a change, of `size` bytes of value (over 256 and compressible, the
    /// change is stored compressed).
    Make { author: u8, size: u16 },
    /// Author `into` takes in everything of author `from`: its next change depends on both.
    Merge { into: u8, from: u8 },
    /// Prepare change `change` (an index into the pool, modulo its length).
    Prepare { change: usize },
    /// Commit preparation `prep` (modulo the number made), with the rows it carries.
    Commit { prep: usize },
    /// Settle preparation `prep`. `applied` is only honoured if its commit landed.
    Settle { prep: usize, applied: bool },
    /// Open the stored items of these changes, in this order (those whose commit landed).
    Decrypt { changes: Vec<usize> },
    /// A membership change of the document: its key epoch moves.
    Membership,
}

/// What one step answered, in terms both subjects share.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Seen {
    /// The operation did not apply to the script's state (nothing to commit, say).
    Skipped,
    Made,
    Prepared {
        /// The epoch it reports, from the epoch the script began at.
        epoch: u64,
        /// Whether the rows carry CGKA operations: a rotation, or what a preparation had to
        /// catch up on.
        cgka: bool,
    },
    Refused,
    Committed,
    Stale,
    Settled,
    /// Each item opened to the plaintext of the change it was made of, or `None` for no key.
    Opened(Vec<Option<bool>>),
    OpenRefused,
    Membership,
    /// After everything was settled and the document read again from the rows: each landed
    /// commit opened to its plaintext, or `None` for no key.
    Reloaded(Vec<Option<bool>>),
}

/// The two implementations of [`Cipher`], with the other half of a Document's side: committing
/// what a preparation carries, and changing membership.
trait Subject {
    fn cipher(&self) -> &impl Cipher;
    /// The individual the document is a view of, which is who writes it.
    fn who(&self) -> IndividualId;
    /// The document's key epoch in the store.
    async fn epoch(&self) -> u64;
    /// Commit the plan that carries `prepared`'s rows under the epoch it reports.
    async fn commit(&self, prepared: &Prepared) -> Verdict;
    async fn membership(&self);
    /// Read the document again from the rows, as a node does that was restarted or told another
    /// process moved it (the fake holds nothing a restart loses).
    async fn reload(&self);
}

/// The strict fake over its own database.
struct Strict {
    cipher: FakeCipher,
    rig: std::sync::Arc<Rig<Database>>,
}

impl Strict {
    async fn new() -> Self {
        let rig = std::sync::Arc::new(Rig::on(fresh_db().await).await);
        Self {
            cipher: FakeCipher::new(std::sync::Arc::clone(&rig)),
            rig,
        }
    }
}

impl Subject for Strict {
    fn cipher(&self) -> &impl Cipher {
        &self.cipher
    }

    fn who(&self) -> IndividualId {
        fixture_individual()
    }

    async fn epoch(&self) -> u64 {
        self.rig.epoch(DOC as u8).await
    }

    async fn commit(&self, prepared: &Prepared) -> Verdict {
        let mut commit = self
            .rig
            .plan(vec![Doc::new(DOC as u8).if_epoch(prepared.epoch)])
            .await;
        commit.keyhive = std::collections::BTreeMap::from([(self.rig.who, prepared.rows.clone())]);
        self.rig.exec.execute(commit).await.unwrap()
    }

    async fn membership(&self) {
        self.cipher.membership_change(DOC as u8).await;
    }

    async fn reload(&self) {}
}

/// The keyhive driver over a real SQLite hive that holds a document, with a third party to add
/// to it and remove from it.
struct Real<'a> {
    handle: &'a Mine,
    world: &'a World<Database>,
    scene: &'a Scene,
    third: keyhive_crypto::identifier::Identifier,
    member: std::cell::Cell<bool>,
}

impl Subject for Real<'_> {
    fn cipher(&self) -> &impl Cipher {
        self.handle
    }

    fn who(&self) -> IndividualId {
        self.handle.us
    }

    async fn epoch(&self) -> u64 {
        super::locked::epoch(self.world, self.scene.doc).await
    }

    async fn commit(&self, prepared: &Prepared) -> Verdict {
        executor(self.world)
            .execute(plan(self.world.us, self.scene.doc, prepared))
            .await
            .unwrap()
    }

    async fn membership(&self) {
        let resource = MemberedId::DocumentId(self.scene.doc);
        let change = if self.member.replace(!self.member.get()) {
            Membership::Revoke {
                who: self.third,
                resource,
                retain_others: false,
            }
        } else {
            Membership::Add {
                who: self.third,
                resource,
                can: Power::Read,
            }
        };
        self.handle.membership(change).await.unwrap();
    }

    async fn reload(&self) {
        self.handle.evict(DOC);
    }
}

/// Run `body` against a real hive that has ingested the founder's events and the third party's
/// introduction.
async fn on_real<T>(body: impl AsyncFnOnce(Real<'_>) -> T) -> T {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let third_id = third.id().into();
    driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        handle.ingest(7, &intro).await.unwrap();
        body(Real {
            handle: &handle,
            world: &world,
            scene: &scene,
            third: third_id,
            member: std::cell::Cell::new(false),
        })
        .await
    })
    .await
    .0
}

/// Authors' documents, and every change they made, in order.
struct Pool {
    authors: Vec<automerge::AutoCommit>,
    changes: Vec<Plain>,
    counter: u64,
}

impl Pool {
    fn new() -> Self {
        Self {
            authors: (0..3).map(|_| automerge::AutoCommit::new()).collect(),
            changes: Vec::new(),
            counter: 0,
        }
    }

    fn make(&mut self, author: u8, size: u16) {
        self.counter += 1;
        let doc = &mut self.authors[usize::from(author) % 3];
        doc.put(
            automerge::ROOT,
            format!("k{}", self.counter),
            "v".repeat(usize::from(size)),
        )
        .unwrap();
        doc.commit();
        self.changes
            .push(plain_of(&doc.get_last_local_change().unwrap()));
    }

    fn merge(&mut self, into: u8, from: u8) {
        let (into, from) = (usize::from(into) % 3, usize::from(from) % 3);
        if into != from {
            let mut other = self.authors[from].clone();
            self.authors[into].merge(&mut other).unwrap();
        }
    }
}

/// `change` as the commit to encrypt: its hash, its deps, its chunk bytes.
pub(super) fn plain_of(change: &automerge::Change) -> Plain {
    let mut change = change.clone();
    Plain {
        head: CommitId::new(change.hash().0),
        parents: change
            .deps()
            .iter()
            .map(|dep| CommitId::new(dep.0))
            .collect(),
        bytes: change.bytes().into_owned(),
        fragment: None,
    }
}

/// The stored items of `changes`: those whose commit landed, as sealed blobs of the first
/// preparation that landed for each.
fn stored_items<'a>(pool: &'a Pool, made: &[Made], changes: &[usize]) -> Vec<(&'a Plain, Sealed)> {
    changes
        .iter()
        .filter_map(|change| {
            let change = change % pool.changes.len();
            let made = made
                .iter()
                .find(|made| made.change == change && made.committed == Some(true))?;
            let plain = &pool.changes[change];
            let sealed = Sealed {
                // the script's items are loose commits; fragments have a test of their own
                // (`a_fragment_opens_to_its_bundle_on_both`)
                kind: Kind::Commit,
                head: plain.head,
                parents: plain.parents.clone(),
                blob: made.prepared.ciphertexts[0].clone(),
            };
            Some((plain, sealed))
        })
        .collect()
}

/// A preparation, and what the script has done with it.
struct Made {
    change: usize,
    prepared: Prepared,
    /// `Some(landed)` once committed: whether the commit landed or was stale.
    committed: Option<bool>,
    /// How many membership changes the script had made when it committed.
    memberships: usize,
    settled: bool,
}

/// Run `ops` against `subject`, answering what each step saw and the epoch after it, counted
/// from the epoch the subject began at.
async fn run<S: Subject>(subject: &S, ops: &[Op]) -> Vec<(Seen, u64)> {
    let base = subject.epoch().await;
    let mut pool = Pool::new();
    let mut made: Vec<Made> = Vec::new();
    let mut seen = Vec::new();
    let mut memberships = 0;
    // a membership change ran past a landed commit that was then applied: keyhive refused the
    // apply and reloads the document, which waits for every preparation of it to be settled
    let mut reloading = false;
    for op in ops {
        let step = match op {
            Op::Make { author, size } => {
                pool.make(*author, *size);
                Seen::Made
            }
            Op::Merge { into, from } => {
                pool.merge(*into, *from);
                Seen::Made
            }
            // The boundary holds a document's next preparation and decryption until that reload
            // has happened, and the reload waits for the preparations outstanding. The Document
            // machine keeps one batch between its preparation and settle (cipher contract, rule
            // 3), so it is not waiting on a call of its own there; a script that did would hang,
            // not disagree.
            Op::Prepare { .. } | Op::Decrypt { .. }
                if reloading && made.iter().any(|made| !made.settled) =>
            {
                Seen::Skipped
            }
            Op::Prepare { change } if !pool.changes.is_empty() => {
                let change = change % pool.changes.len();
                match subject
                    .cipher()
                    .prepare_encrypt(DOC, subject.who(), vec![pool.changes[change].clone()])
                    .await
                {
                    Ok(prepared) => {
                        let step = Seen::Prepared {
                            epoch: prepared.epoch - base,
                            cgka: !prepared.rows.cgka_ops.is_empty(),
                        };
                        made.push(Made {
                            change,
                            prepared,
                            committed: None,
                            memberships: 0,
                            settled: false,
                        });
                        step
                    }
                    Err(Refused) => Seen::Refused,
                }
            }
            Op::Commit { prep } if !made.is_empty() => {
                let at = prep % made.len();
                let made = &mut made[at];
                if made.committed.is_some() || made.settled {
                    Seen::Skipped
                } else {
                    let landed =
                        matches!(subject.commit(&made.prepared).await, Verdict::Committed(_));
                    made.committed = Some(landed);
                    made.memberships = memberships;
                    if landed { Seen::Committed } else { Seen::Stale }
                }
            }
            Op::Settle { prep, applied } if !made.is_empty() => {
                let at = prep % made.len();
                let made = &mut made[at];
                if made.settled {
                    Seen::Skipped
                } else {
                    let applied = *applied && made.committed == Some(true);
                    reloading |= applied && made.memberships != memberships;
                    // a dropped preparation that carried a rotation has its document read again
                    // from the rows too, which waits as well (its commit may have landed)
                    reloading |= !applied && !made.prepared.rows.cgka_ops.is_empty();
                    subject.cipher().settle(made.prepared.token, applied);
                    made.settled = true;
                    Seen::Settled
                }
            }
            Op::Decrypt { changes } if !pool.changes.is_empty() => {
                let items = stored_items(&pool, &made, changes);
                if items.is_empty() {
                    Seen::Skipped
                } else {
                    let sealed = items.iter().map(|(_, sealed)| sealed.clone()).collect();
                    match subject.cipher().decrypt(DOC, sealed).await {
                        Ok(opened) => Seen::Opened(
                            opened
                                .into_iter()
                                .zip(&items)
                                .map(|(opened, (plain, _))| match opened {
                                    Opened::Plain(bytes) => Some(bytes == plain.bytes),
                                    Opened::NoKey => None,
                                })
                                .collect(),
                        ),
                        Err(Refused) => Seen::OpenRefused,
                    }
                }
            }
            Op::Membership => {
                subject.membership().await;
                memberships += 1;
                Seen::Membership
            }
            _ => Seen::Skipped,
        };
        if reloading && made.iter().all(|made| made.settled) {
            reloading = false;
        }
        seen.push((step, subject.epoch().await - base));
    }
    // every preparation is settled exactly once: what landed is applied, the rest dropped
    for made in made.iter().filter(|made| !made.settled) {
        subject
            .cipher()
            .settle(made.prepared.token, made.committed == Some(true));
    }
    // The durability law: what landed is durable with its commit, so once the document is read
    // again from the rows every landed commit opens, whether its preparation was applied, was
    // refused after a membership change, or was dropped (contract 9a). Reported as the last step.
    subject.reload().await;
    let changes: Vec<usize> = (0..pool.changes.len()).collect();
    let items = stored_items(&pool, &made, &changes);
    let opened = if items.is_empty() {
        Vec::new()
    } else {
        let sealed = items.iter().map(|(_, sealed)| sealed.clone()).collect();
        subject
            .cipher()
            .decrypt(DOC, sealed)
            .await
            .expect("keyhive does not refuse what it made")
            .into_iter()
            .zip(&items)
            .map(|(opened, (plain, _))| match opened {
                Opened::Plain(bytes) => Some(bytes == plain.bytes),
                Opened::NoKey => None,
            })
            .collect()
    };
    seen.push((Seen::Reloaded(opened), subject.epoch().await - base));
    seen
}

/// Whether a run's last step, the read-again, opened every landed commit.
fn every_landed_commit_opens(seen: &[(Seen, u64)]) -> bool {
    match seen.last() {
        Some((Seen::Reloaded(opened), _)) => opened.iter().all(|opened| *opened == Some(true)),
        other => panic!("a run ends with its read-again, not {other:?}"),
    }
}

/// Both subjects' answers to `ops`.
async fn both(ops: &[Op]) -> (Vec<(Seen, u64)>, Vec<(Seen, u64)>) {
    let fake = run(&Strict::new().await, ops).await;
    let real = on_real(async |real| run(&real, ops).await).await;
    (fake, real)
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => (0..3u8, prop_oneof![Just(1u16), Just(40), Just(600)])
            .prop_map(|(author, size)| Op::Make { author, size }),
        1 => (0..3u8, 0..3u8).prop_map(|(into, from)| Op::Merge { into, from }),
        4 => (0..8usize).prop_map(|change| Op::Prepare { change }),
        4 => (0..8usize).prop_map(|prep| Op::Commit { prep }),
        4 => (0..8usize, any::<bool>()).prop_map(|(prep, applied)| Op::Settle { prep, applied }),
        2 => proptest::collection::vec(0..8usize, 0..4).prop_map(|changes| Op::Decrypt { changes }),
        1 => Just(Op::Membership),
    ]
}

/// A trace to read when the two disagree.
fn explain(ops: &[Op], fake: &[(Seen, u64)], real: &[(Seen, u64)]) -> String {
    let mut out = String::new();
    for (index, op) in ops.iter().enumerate() {
        out += &format!(
            "{index}: {op:?}\n    fake {:?}\n    real {:?}\n",
            fake[index], real[index]
        );
    }
    if let (Some(fake), Some(real)) = (fake.get(ops.len()), real.get(ops.len())) {
        out += &format!("read again\n    fake {fake:?}\n    real {real:?}\n");
    }
    out
}

/// Run `ops` on both and answer what they saw, after checking that they agree.
async fn agree(ops: &[Op]) -> Vec<(Seen, u64)> {
    let (fake, real) = both(ops).await;
    assert_eq!(
        fake,
        real,
        "the fake and the real cipher disagree:\n{}",
        explain(ops, &fake, &real)
    );
    assert!(
        every_landed_commit_opens(&fake),
        "a landed commit does not open after the document is read again:\n{}",
        explain(ops, &fake, &real)
    );
    fake
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    #[test]
    fn the_strict_fake_answers_what_keyhive_answers(ops in proptest::collection::vec(op(), 0..16)) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (fake, real) = runtime.block_on(both(&ops));
        prop_assert_eq!(&fake, &real, "{}", explain(&ops, &fake, &real));
        prop_assert!(every_landed_commit_opens(&real), "a landed commit does not open after a read-again:\n{}", explain(&ops, &fake, &real));
    }
}

fn first_change() -> Plain {
    let mut pool = Pool::new();
    pool.make(0, 1);
    pool.changes.remove(0)
}

/// The two historical bugs, at the seam where they showed. A burst of changes whose predecessor
/// was only prepared (not landed) is refused by keyhive with `NoKeyForPredecessor`; the fake
/// refuses it too, and agrees once the predecessor's commit has landed (its key is then stored,
/// even before the settle applies it).
#[tokio::test(flavor = "current_thread")]
async fn a_change_whose_predecessor_was_only_prepared_is_refused_until_it_lands() {
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Prepare { change: 1 },
        Op::Commit { prep: 0 },
        Op::Prepare { change: 1 },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[3].0, Seen::Refused, "prepared only: no key stored yet");
    assert!(
        matches!(seen[5].0, Seen::Prepared { .. }),
        "landed: the key is stored"
    );
}

/// Concatenated changes are not a change: keyhive does not look, but a reader of the bytes
/// crashes (`LeftoverData`), so the fake does the looking on the way in.
#[tokio::test]
#[should_panic(expected = "exactly one automerge change")]
async fn concatenated_changes_are_not_one_change() {
    let (a, b) = {
        let mut pool = Pool::new();
        pool.make(0, 1);
        pool.make(0, 1);
        (pool.changes[0].clone(), pool.changes[1].clone())
    };
    let strict = Strict::new().await;
    let mut both = a.clone();
    both.bytes.extend(&b.bytes);
    strict
        .cipher()
        .prepare_encrypt(DOC, strict.who(), vec![both])
        .await
        .unwrap();
}

#[tokio::test]
#[should_panic(expected = "the head is the change's hash")]
async fn a_head_that_is_not_the_changes_hash_is_refused_by_the_fake() {
    let strict = Strict::new().await;
    let mut plain = first_change();
    plain.head = CommitId::new([9; 32]);
    strict
        .cipher()
        .prepare_encrypt(DOC, strict.who(), vec![plain])
        .await
        .unwrap();
}

#[tokio::test]
#[should_panic(expected = "chunk form")]
async fn a_large_change_in_its_uncompressed_form_is_refused_by_the_fake() {
    let strict = Strict::new().await;
    let mut pool = Pool::new();
    pool.make(0, 600);
    let mut change = pool.authors[0].get_last_local_change().unwrap();
    let mut plain = pool.changes.remove(0);
    plain.bytes = change.raw_bytes().to_vec();
    assert!(plain.bytes.len() > change.bytes().len(), "compressible");
    strict
        .cipher()
        .prepare_encrypt(DOC, strict.who(), vec![plain])
        .await
        .unwrap();
}

#[tokio::test]
#[should_panic(expected = "applied only after its commit landed")]
async fn an_apply_before_the_commit_landed_is_caught_by_the_fake() {
    let strict = Strict::new().await;
    let prepared = strict
        .cipher()
        .prepare_encrypt(DOC, strict.who(), vec![first_change()])
        .await
        .unwrap();
    strict.cipher().settle(prepared.token, true);
    strict.cipher.audit().await;
}

/// A token settled twice, or never prepared: the real machine panics on both, and so does the
/// fake (the messages differ by where the real one finds the token).
#[tokio::test]
#[should_panic(expected = "settl")]
async fn a_double_settle_panics_in_the_fake() {
    let strict = Strict::new().await;
    let prepared = strict
        .cipher()
        .prepare_encrypt(DOC, strict.who(), vec![first_change()])
        .await
        .unwrap();
    strict.cipher().settle(prepared.token, false);
    strict.cipher().settle(prepared.token, false);
}

#[tokio::test]
#[should_panic(expected = "settl")]
async fn a_double_settle_panics_in_the_real_cipher() {
    on_real(async |real| {
        let prepared = real
            .cipher()
            .prepare_encrypt(DOC, real.who(), vec![first_change()])
            .await
            .unwrap();
        real.cipher().settle(prepared.token, false);
        real.cipher().settle(prepared.token, false);
        // the loop panics on the input; give it the turn it needs
        real.epoch().await;
        real.membership().await;
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "settl")]
async fn settling_a_token_never_prepared_panics_in_the_fake() {
    Strict::new().await.cipher().settle(77, false);
}

/// An empty pool, an empty batch and a compressed change, on both.
#[tokio::test(flavor = "current_thread")]
async fn nothing_one_and_a_compressed_change_agree() {
    let empty = agree(&[
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Decrypt { changes: vec![0] },
    ])
    .await;
    // every step was skipped, and the read-again has nothing landed to open
    let (steps, reloaded) = empty.split_at(empty.len() - 1);
    assert!(steps.iter().all(|(seen, _)| *seen == Seen::Skipped));
    assert_eq!(reloaded[0].0, Seen::Reloaded(vec![]));
    assert_eq!(
        Strict::new().await.cipher().decrypt(DOC, vec![]).await,
        Ok(vec![])
    );
    assert_eq!(
        on_real(async |real| real.cipher().decrypt(DOC, vec![]).await).await,
        Ok(vec![])
    );

    let ops = [
        Op::Make {
            author: 0,
            size: 600,
        },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Settle {
            prep: 0,
            applied: true,
        },
        Op::Decrypt {
            changes: vec![0, 0],
        },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[4].0, Seen::Opened(vec![Some(true), Some(true)]));
}

/// A membership change between a preparation and its commit makes the commit stale on both, and
/// the same change prepared again lands.
#[tokio::test(flavor = "current_thread")]
async fn a_membership_change_between_prepare_and_commit_is_stale_on_both() {
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Membership,
        Op::Commit { prep: 0 },
        Op::Settle {
            prep: 0,
            applied: false,
        },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 1 },
        Op::Settle {
            prep: 1,
            applied: true,
        },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[3].0, Seen::Stale);
    assert_eq!(seen[6].0, Seen::Committed);
}

/// Content a write made is not openable between its commit landing and its apply: the rotation
/// it carries is a CGKA operation the instance has not taken in yet, so keyhive answers `NoKey`
/// where the fake once opened it. Once applied, it opens. (A saved proptest seed found this.)
#[tokio::test(flavor = "current_thread")]
async fn a_write_is_not_openable_until_its_rotation_is_applied() {
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Decrypt { changes: vec![0] },
        Op::Settle {
            prep: 0,
            applied: true,
        },
        Op::Decrypt { changes: vec![0] },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[3].0, Seen::Opened(vec![None]));
    assert_eq!(seen[5].0, Seen::Opened(vec![Some(true)]));
}

/// Two changes of one author, the second depending on the first.
fn chain() -> (Plain, Plain) {
    let mut pool = Pool::new();
    pool.make(0, 1);
    pool.make(0, 1);
    let (a, b) = (pool.changes[0].clone(), pool.changes[1].clone());
    assert!(
        b.parents.contains(&a.head),
        "the second depends on the first"
    );
    (a, b)
}

/// What both ciphers promise of a batch: one preparation, a ciphertext and a PCS update hash per
/// change, a content key per change, and a change may name an earlier one of its batch as a
/// predecessor though nothing of it is stored.
async fn a_batch_chains_through_its_own_items<C: Cipher>(cipher: &C, by: IndividualId) {
    let (a, b) = chain();
    let prepared = cipher
        .prepare_encrypt(DOC, by, vec![a.clone(), b.clone()])
        .await
        .expect("the second names the first, which is in its batch");
    assert_eq!(prepared.ciphertexts.len(), 2);
    assert_eq!(prepared.pcs_update_hashes.len(), 2);
    let keyed: Vec<_> = prepared
        .rows
        .content_keys
        .iter()
        .map(|(_, content_ref, _)| *content_ref)
        .collect();
    // a key per change, in order (the fake adds a marker row of its own after them, to tell its
    // preparations' commits apart)
    assert_eq!(keyed[..2], [*a.head.as_bytes(), *b.head.as_bytes()]);
    cipher.settle(prepared.token, false);
}

/// The same two changes in the other order name a parent that is neither stored nor earlier in the
/// batch.
async fn a_batch_names_only_earlier_items<C: Cipher>(cipher: &C, by: IndividualId) {
    let (a, b) = chain();
    assert!(
        cipher.prepare_encrypt(DOC, by, vec![b, a]).await.is_err(),
        "a parent that comes later in the batch is not held"
    );
}

#[tokio::test]
async fn a_batch_chains_in_the_fake() {
    let strict = Strict::new().await;
    a_batch_chains_through_its_own_items(strict.cipher(), strict.who()).await;
    a_batch_names_only_earlier_items(strict.cipher(), strict.who()).await;
}

#[tokio::test]
async fn a_batch_chains_in_the_real_cipher() {
    on_real(async |real| {
        a_batch_chains_through_its_own_items(real.cipher(), real.who()).await;
        a_batch_names_only_earlier_items(real.cipher(), real.who()).await;
    })
    .await;
}

/// A commit that landed but was reported failed is settled as dropped (contract 7): keyhive never
/// took its rotation in, so until the document is read again from the rows its content has no key.
/// The preparation carried a rotation, so the dropped settle has the document read again, and
/// the write that did land opens, the first one of the document included. (Found by a proptest run:
/// `Make, Prepare, Commit, Settle { applied: false }, Decrypt`.) Where the write was not the
/// first, the same.
#[tokio::test(flavor = "current_thread")]
async fn a_landed_write_whose_preparation_was_dropped_opens_once_the_document_is_read_again() {
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Settle {
            prep: 0,
            applied: false,
        },
        Op::Decrypt { changes: vec![0] },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[4].0, Seen::Opened(vec![Some(true)]));
    // and a write after it names it as a predecessor, which needs its key
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Settle {
            prep: 0,
            applied: false,
        },
        Op::Prepare { change: 1 },
        Op::Commit { prep: 1 },
        Op::Settle {
            prep: 1,
            applied: true,
        },
        Op::Decrypt {
            changes: vec![0, 1],
        },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[8].0, Seen::Opened(vec![Some(true), Some(true)]));
}

/// A membership change between a write's commit and its apply (contract 9a): the apply is refused,
/// the document is read again from the rows, which hold the rotation and its leaf secret, and the
/// write opens, for the author as for every later write. The rotation is concurrent with the
/// change, so the next write rotates again.
#[tokio::test(flavor = "current_thread")]
async fn a_membership_change_between_commit_and_apply_does_not_lose_the_write() {
    let make = Op::Make { author: 0, size: 1 };
    let ops = [
        make.clone(),
        make,
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Membership,
        Op::Settle {
            prep: 0,
            applied: true,
        },
        Op::Decrypt { changes: vec![0] },
        Op::Prepare { change: 1 },
        Op::Commit { prep: 1 },
        Op::Settle {
            prep: 1,
            applied: true,
        },
        Op::Decrypt {
            changes: vec![0, 1],
        },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[6].0, Seen::Opened(vec![Some(true)]));
    assert_eq!(seen[10].0, Seen::Opened(vec![Some(true), Some(true)]));
}

/// The same with a Revoke between the commit and the apply (the third party is a member after the
/// first membership change, so a second one removes it).
#[tokio::test(flavor = "current_thread")]
async fn a_revoke_between_commit_and_apply_does_not_lose_the_write() {
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Membership,
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Membership,
        Op::Settle {
            prep: 0,
            applied: true,
        },
        Op::Decrypt { changes: vec![0] },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[6].0, Seen::Opened(vec![Some(true)]));
}

/// Other preparations of the same content, still held, do not hide a write whose own preparation
/// was applied: its rotation is in memory. (A stress run of the property found this.)
#[tokio::test(flavor = "current_thread")]
async fn an_applied_write_opens_though_another_preparation_of_it_is_held() {
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Prepare { change: 0 },
        Op::Prepare { change: 0 },
        Op::Settle {
            prep: 0,
            applied: true,
        },
        Op::Decrypt { changes: vec![0] },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[6].0, Seen::Opened(vec![Some(true)]));
}

/// Dropping another preparation of a write that was applied leaves it openable: the rotation is
/// in memory. (A stress run of the property found this.)
#[tokio::test(flavor = "current_thread")]
async fn dropping_a_second_preparation_of_an_applied_write_leaves_it_open() {
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Prepare { change: 0 },
        Op::Settle {
            prep: 0,
            applied: true,
        },
        Op::Settle {
            prep: 1,
            applied: false,
        },
        Op::Decrypt { changes: vec![0] },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[6].0, Seen::Opened(vec![Some(true)]));
}

/// A ciphertext opens with the rotation it was made under, which only a landed commit has in the
/// rows: of two preparations of one change, the one whose commit landed opens when the document is
/// read again, whichever of them was applied or dropped. (A stress run of the property found this.)
#[tokio::test(flavor = "current_thread")]
async fn only_the_preparation_whose_commit_landed_opens() {
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        // stale: the first one's rotation moved the epoch
        Op::Commit { prep: 1 },
        // dropped (it did not land), which has the document read again
        Op::Settle {
            prep: 1,
            applied: true,
        },
        // the first one is still held: the read-again waits for it, and the script does not call
        // meanwhile
        Op::Decrypt { changes: vec![0] },
        Op::Settle {
            prep: 0,
            applied: false,
        },
        Op::Decrypt { changes: vec![0] },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[6].0, Seen::Skipped);
    assert_eq!(seen[8].0, Seen::Opened(vec![Some(true)]));
}

/// A script that prepares or decrypts again while a refused apply's reload waits on an outstanding preparation
/// would hang the real boundary; the runner does not issue that call.
#[tokio::test(flavor = "current_thread")]
async fn a_call_that_would_wait_on_its_own_reload_is_not_issued() {
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Membership,
        Op::Prepare { change: 0 },
        Op::Settle {
            prep: 0,
            applied: true,
        },
        Op::Prepare { change: 0 },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[6].0, Seen::Skipped);
}

/// The same for a decryption (a stress run hung on it).
#[tokio::test(flavor = "current_thread")]
async fn a_decryption_that_would_wait_on_a_reload_is_not_issued() {
    let ops = [
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Prepare { change: 0 },
        Op::Membership,
        Op::Settle {
            prep: 0,
            applied: true,
        },
        Op::Decrypt { changes: vec![0] },
    ];
    let seen = agree(&ops).await;
    assert_eq!(seen[6].0, Seen::Skipped);
}

/// The planted bug of the durability law: a rotation's leaf secret left out of the rows its commit
/// carries. Memory still holds it where the apply went through, so only the paths that read the
/// rows to learn it (a refused apply, a dropped preparation) lose the write, and the law's
/// read-again step reports it.
#[tokio::test(flavor = "current_thread")]
async fn a_leaf_secret_left_out_of_the_commit_is_caught_by_the_durability_law() {
    let refused_apply = [
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Membership,
        Op::Settle {
            prep: 0,
            applied: true,
        },
    ];
    let dropped = [
        Op::Make { author: 0, size: 1 },
        Op::Prepare { change: 0 },
        Op::Commit { prep: 0 },
        Op::Settle {
            prep: 0,
            applied: false,
        },
    ];
    for ops in [&refused_apply[..], &dropped[..]] {
        let healthy = on_real(async |real| run(&real, ops).await).await;
        assert!(every_landed_commit_opens(&healthy), "{healthy:?}");
        let planted = on_real(async |real| {
            real.world
                .hive
                .drop_rotation_secret
                .store(true, std::sync::atomic::Ordering::SeqCst);
            run(&real, ops).await
        })
        .await;
        assert!(
            !every_landed_commit_opens(&planted),
            "the planted bug was not caught: {planted:?}"
        );
    }
}

/// A fragment is a second encryption of its head's content (cipher contract 4a): committed with
/// the head's commit, it opens to its bundle, beside the commit it shares a head with. (The fake
/// once opened fragments only for hand-built remote trees; this runs it on a fragment its own
/// preparation made.)
async fn a_fragment_opens_to_its_bundle_beside_its_head<S: Subject>(
    subject: &S,
    plain: Plain,
) -> Result<Vec<Opened>, Refused> {
    let prepared = subject
        .cipher()
        .prepare_encrypt(DOC, subject.who(), vec![plain.clone()])
        .await
        .expect("the first change encrypts");
    assert!(matches!(
        subject.commit(&prepared).await,
        Verdict::Committed(_)
    ));
    subject.cipher().settle(prepared.token, true);
    let fragment = Sealed {
        kind: Kind::Fragment,
        head: plain.head,
        parents: std::collections::BTreeSet::new(),
        blob: prepared.fragments[0]
            .clone()
            .expect("the change heads a fragment"),
    };
    let commit = Sealed {
        kind: Kind::Commit,
        head: plain.head,
        parents: plain.parents.clone(),
        blob: prepared.ciphertexts[0].clone(),
    };
    subject.cipher().decrypt(DOC, vec![fragment, commit]).await
}

#[tokio::test(flavor = "current_thread")]
async fn a_fragment_opens_to_its_bundle_on_both() {
    let mut plain = first_change();
    plain.fragment = Some(vec![7_u8; 33]);
    let expected = Ok(vec![
        Opened::Plain(vec![7_u8; 33]),
        Opened::Plain(plain.bytes.clone()),
    ]);
    let strict = Strict::new().await;
    let fake = a_fragment_opens_to_its_bundle_beside_its_head(&strict, plain.clone()).await;
    let real =
        on_real(async |real| a_fragment_opens_to_its_bundle_beside_its_head(&real, plain).await)
            .await;
    assert_eq!(real, expected, "keyhive");
    assert_eq!(fake, expected, "the fake");
}
