//! Who may write what a Document shows. A change materializes only if its author has **ever**
//! held `Edit` over the document in the hive's Keyline (`positive_power`, which a revocation
//! never lowers, so the answer does not depend on the order grants and revocations arrive in).
//! Every byte is stored and served as before; the backend leaves the items of any other author
//! out of a read, and automerge holds back the descendants of a change it never received. A
//! keyhive move (a grant ingested) makes a Document read again. An author that held `Edit` and
//! holds it no more is cut by its revocation's `retain` watermark: only the changes that are
//! ancestors of (or equal to) the heads the revoker had applied count, a document the watermark
//! does not name fails closed, concurrent revocations intersect, a late revocation rebuilds a
//! Document that applied what it now rules out, and a re-issued delegation re-admits (see
//! `backend`'s docs, and the `watermark` section below).
//!
//! These stay on the fake cipher: they arrive commits signed by arbitrary authors (`[7; 32]`)
//! and hand-write the Keyline grants and revocations that author is judged by, neither of which
//! real keyhive can be made to issue for a key that is not one of its members. What they check
//! is the backend's reading of the Keyline, not decryption.

use std::sync::atomic::Ordering;
use std::time::Duration;

use keyhive_core::content::heads::ContentHeads;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline::revocation::Revocation;
use keyline::test_utils::delegation;
use keyline::test_utils::id;
use keyline::test_utils::revocation;
use keyline::test_utils::signed;
use keyline_sqlite::SqliteKeyline;

use super::fragments::WRITER;
use super::fragments::arrive;
use super::fragments::commit_id;
use super::fragments::sealed_commit_by;
use super::*;
use crate::document::Handle;
use crate::document::driver::Input;
use crate::hub::Notice;

/// The author whose standing the tests vary: a key the Keyline knows nothing of until it is
/// granted something.
const AUTHOR: u8 = 7;

/// A history of three changes, `a`, `b` and `c`, each depending on the one before. `a` and `c`
/// are signed by the document's writer and `b` by [`AUTHOR`]: so `c` is the descendant of a
/// change that may not materialize.
async fn arrive_chain(world: &World) -> Vec<automerge::Change> {
    arrive_by(world, &["a", "b", "c"], &[WRITER, AUTHOR, WRITER]).await
}

/// A history of one change per key, each depending on the one before, signed by `authors`.
async fn arrive_by(world: &World, keys: &[&'static str], authors: &[u8]) -> Vec<automerge::Change> {
    let chain = author_chain(keys);
    for (change, author) in chain.iter().zip(authors.iter().copied()) {
        let commit = sealed_commit_by(
            author,
            tree(0),
            commit_id(change.hash()),
            change.deps().iter().copied().map(commit_id).collect(),
            change.raw_bytes(),
        )
        .await;
        arrive(&world.rig, 0, vec![commit], vec![]).await;
    }
    chain
}

fn document() -> Identifier {
    Identifier::from(doc_key(0))
}

/// The Keyline of the world's database, in the shape the hive stores revocations in.
type Watermarks = ContentHeads<crate::cipher::Ref>;

fn keyline(world: &World) -> SqliteKeyline<Watermarks, Database> {
    SqliteKeyline::<Watermarks, Database>::new(world.db.clone())
}

/// The delegation of `power` over the document to [`AUTHOR`], by the document itself.
fn granted(power: Power) -> keyline::test_utils::Issued<keyline::delegation::Delegation> {
    delegation(document(), id(AUTHOR), document(), power)
}

async fn grant(world: &World, power: Power) {
    Keyline::<future_form::Sendable>::insert(&keyline(world), vec![signed(granted(power))])
        .await
        .expect("the grant is ingested");
}

/// The revocation of the grant of `power` to [`AUTHOR`] that retains, for the documents of
/// `retain`, the heads it names.
fn revoking(
    power: Power,
    retain: impl IntoIterator<Item = (Identifier, Vec<automerge::ChangeHash>)>,
) -> keyline::test_utils::Issued<Revocation<Watermarks>> {
    revocation::<Watermarks>(document(), granted(power).digest()).retaining(
        retain
            .into_iter()
            .map(|(subject, heads)| (subject, heads.iter().map(|head| head.0).collect()))
            .collect(),
    )
}

async fn insert(world: &World, revocation: keyline::test_utils::Issued<Revocation<Watermarks>>) {
    Keyline::<future_form::Sendable>::insert(&keyline(world), vec![signed(revocation)])
        .await
        .expect("the revocation is ingested");
}

/// Revoke the `Edit` grant of [`AUTHOR`], retaining the heads `heads` of the document.
async fn revoke_retaining(world: &World, heads: &[automerge::ChangeHash]) {
    insert(world, revoking(Power::Edit, [(document(), heads.to_vec())])).await;
}

/// What the Document shows of the first `N` of `a`, `b`, `c` and `d`.
async fn shown<const N: usize>(doc: &DocumentHandle<Out>, handle: Handle) -> [bool; N] {
    let mut shown = [false; N];
    for (slot, key) in shown.iter_mut().zip(["a", "b", "c", "d"]) {
        *slot = doc.read(handle, get(key)).await.unwrap().is_some();
    }
    shown
}

/// Tell the Document the keyhive moved, as the Hub does when a grant is ingested, and wait for
/// it to show `expected`.
async fn moved_until<const N: usize>(
    doc: &DocumentHandle<Out>,
    handle: Handle,
    expected: [bool; N],
) {
    doc.send(Input::Notice(Notice {
        readable: Some(true),
        epoch: Some(0),
        ..Notice::default()
    }));
    let waited = tokio::time::timeout(Duration::from_secs(30), async {
        while shown(doc, handle).await != expected {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "the document never showed {expected:?}");
}

/// The law: nothing of a never-editor's change, or of its descendants, is applied, though the
/// whole history is stored.
async fn never_editors_change_is_withheld(plant: bool) {
    let mut world = World::new().await;
    if plant {
        world
            .backend
            .inner
            .everyone_edits
            .store(true, Ordering::SeqCst);
    }
    arrive_chain(&world).await;
    assert_eq!(world.commits(0).await.len(), 3, "all of it is stored");

    let doc = world.start(0).await;
    let handle = doc.open().await;
    assert_eq!(shown(&doc, handle).await, [true, false, false]);
    doc.close(handle);
    drop(doc);
    world.finish().await;
}

#[test]
fn a_never_editors_change_and_its_descendants_are_not_applied() {
    local(never_editors_change_is_withheld(false));
}

/// A store that applies everyone's changes is caught by the law above.
#[test]
fn a_backend_that_applies_every_author_is_caught() {
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        local(never_editors_change_is_withheld(true));
    }))
    .is_err();
    assert!(
        caught,
        "the law did not catch a backend that applies everyone"
    );
}

/// A reader or a relay is no editor: its grant does not make its change appear.
#[test]
fn a_grant_below_edit_applies_nothing() {
    local(async {
        let mut world = World::new().await;
        arrive_chain(&world).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        for power in [Power::Relay, Power::Read] {
            grant(&world, power).await;
            doc.send(Input::Notice(Notice {
                readable: Some(true),
                epoch: Some(0),
                ..Notice::default()
            }));
            assert_eq!(shown(&doc, handle).await, [true, false, false]);
        }
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// The grant arrives after the content: the Document reads again on the keyhive move and shows
/// the change and its descendants. A revocation afterwards that retains the whole history (its
/// watermark is the heads that include them) does not unapply them, in this Document or in one
/// hydrated afresh.
#[test]
fn a_later_grant_applies_them_and_a_later_revocation_that_retains_them_does_not_unapply() {
    local(async {
        let mut world = World::new().await;
        let chain = arrive_chain(&world).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, [true, false, false]);

        grant(&world, Power::Edit).await;
        moved_until(&doc, handle, [true, true, true]).await;

        revoke_retaining(&world, &[chain[2].hash()]).await;
        doc.send(Input::Notice(Notice {
            readable: Some(true),
            epoch: Some(0),
            ..Notice::default()
        }));
        assert_eq!(shown(&doc, handle).await, [true, true, true]);
        doc.close(handle);
        world.stop(0, doc).await;

        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(
            shown(&doc, handle).await,
            [true, true, true],
            "a Document hydrated after the revocation still applies what its author wrote"
        );
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// The grant arrives before the content.
#[test]
fn a_grant_before_the_content_applies_it_on_arrival() {
    local(async {
        let mut world = World::new().await;
        grant(&world, Power::Edit).await;
        arrive_chain(&world).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, [true, true, true]);
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

// ── the watermark ───────────────────────────────────────────────────────────────────────────
//
// A history `a` (the writer), then `b`, `c` and `d` by [`AUTHOR`], each on the one before. A
// revocation of AUTHOR that retains the heads `[b]` keeps `a` and `b` and cuts `c` and `d`.

const CUT: [bool; 4] = [true, true, false, false];

async fn arrive_cut_history(world: &World) -> Vec<automerge::Change> {
    arrive_by(
        world,
        &["a", "b", "c", "d"],
        &[WRITER, AUTHOR, AUTHOR, AUTHOR],
    )
    .await
}

/// The law: a revoked author's change outside the watermark is withheld, one inside it is
/// applied, and the descendants of a withheld change wait with it. The whole history is stored.
async fn watermark_cuts_a_revoked_author(plant: bool) {
    let mut world = World::new().await;
    if plant {
        world
            .backend
            .inner
            .ignore_watermark
            .store(true, Ordering::SeqCst);
    }
    let chain = arrive_cut_history(&world).await;
    grant(&world, Power::Edit).await;
    revoke_retaining(&world, &[chain[1].hash()]).await;
    assert_eq!(world.commits(0).await.len(), 4, "all of it is stored");
    let doc = world.start(0).await;
    let handle = doc.open().await;
    assert_eq!(shown(&doc, handle).await, CUT);
    doc.close(handle);
    drop(doc);
    world.finish().await;
}

#[test]
fn a_revoked_authors_change_outside_the_watermark_is_withheld_and_one_inside_applies() {
    local(watermark_cuts_a_revoked_author(false));
}

/// A backend that does not enforce the watermark (a revoked author is an editor) is caught.
#[test]
fn a_backend_that_ignores_the_watermark_is_caught() {
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        local(watermark_cuts_a_revoked_author(true));
    }))
    .is_err();
    assert!(
        caught,
        "the law did not catch a backend that ignores the watermark"
    );
}

/// The verdict is the same whatever order the content, the grant and the revocation arrive in
/// (a revocation that arrives before the delegation it revokes waits for it).
#[test]
fn the_verdict_does_not_depend_on_the_order_things_arrive_in() {
    #[derive(Clone, Copy, Debug)]
    enum Arrival {
        Content,
        Grant,
        Revoke,
    }
    use Arrival::*;
    for order in [
        [Content, Grant, Revoke],
        [Content, Revoke, Grant],
        [Grant, Content, Revoke],
        [Grant, Revoke, Content],
        [Revoke, Content, Grant],
        [Revoke, Grant, Content],
    ] {
        local(async move {
            let mut world = World::new().await;
            // the history is built once, so its hashes are fixed before anything arrives
            let chain = author_chain(&["a", "b", "c", "d"]);
            for arrival in order {
                match arrival {
                    Content => {
                        for (change, author) in chain.iter().zip([WRITER, AUTHOR, AUTHOR, AUTHOR]) {
                            let commit = sealed_commit_by(
                                author,
                                tree(0),
                                commit_id(change.hash()),
                                change.deps().iter().copied().map(commit_id).collect(),
                                change.raw_bytes(),
                            )
                            .await;
                            arrive(&world.rig, 0, vec![commit], vec![]).await;
                        }
                    }
                    Grant => grant(&world, Power::Edit).await,
                    Revoke => revoke_retaining(&world, &[chain[1].hash()]).await,
                }
            }
            let doc = world.start(0).await;
            let handle = doc.open().await;
            assert_eq!(shown(&doc, handle).await, CUT, "arrival order {order:?}");
            doc.close(handle);
            drop(doc);
            world.finish().await;
        });
    }
}

/// A revocation that arrives after the Document applied the author's changes rebuilds it
/// without the ones outside the watermark, from storage (the stored bytes are all still there).
#[test]
fn a_late_revocation_rebuilds_the_document_without_what_is_outside_the_watermark() {
    local(async {
        let mut world = World::new().await;
        let chain = arrive_cut_history(&world).await;
        grant(&world, Power::Edit).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, [true; 4]);

        revoke_retaining(&world, &[chain[1].hash()]).await;
        moved_until(&doc, handle, CUT).await;
        assert_eq!(world.commits(0).await.len(), 4, "nothing was dropped");

        // a Document hydrated afresh agrees
        doc.close(handle);
        world.stop(0, doc).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, CUT);
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// Law 12 assumes a Document that hydrates holds its own last change and continues its sequence.
/// A change the Document made on top of an author's change, which a late revocation then
/// withholds, waits with it (automerge holds back the descendants of a change it lacks): the
/// rebuilt Document does not hold its own change, and a write now would make a second change
/// with the same actor and sequence number, which the next hydration of the tree (here or at any
/// reader) cannot apply (`DuplicateSeqNumber`, a panic). The Document must not write under an
/// actor whose stored change it does not hold.
#[test]
fn a_write_after_a_late_revocation_withheld_the_documents_own_change_repeats_no_sequence_number() {
    local(async {
        let mut world = World::new().await;
        let chain = arrive_by(&world, &["a", "b"], &[WRITER, AUTHOR]).await;
        grant(&world, Power::Edit).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, [true, true]);
        // the Document's own change, on top of the author's
        doc.write(handle, fixture_individual(), put("mine", "1"))
            .await
            .unwrap();

        // the author is revoked, retaining only `a`: `b` is withheld and `mine` waits with it
        revoke_retaining(&world, &[chain[0].hash()]).await;
        moved_until(&doc, handle, [true, false]).await;
        assert_eq!(doc.read(handle, get("mine")).await.unwrap(), None);

        // writing again must not reuse the sequence number `mine` has
        doc.write(handle, fixture_individual(), put("again", "2"))
            .await
            .unwrap();
        doc.close(handle);
        world.stop(0, doc).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(
            doc.read(handle, get("again")).await.unwrap().as_deref(),
            Some("2"),
            "the second write survives a hydration of the tree"
        );
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// A document the revocation does not name, or names with no heads, fails closed: none of the
/// revoked author's changes on it apply, those from before the revocation included.
#[test]
fn a_revocation_that_names_nothing_for_the_document_withholds_all_of_its_authors_changes() {
    local(async {
        let mut world = World::new().await;
        arrive_cut_history(&world).await;
        grant(&world, Power::Edit).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, [true; 4]);

        // names another document only
        let other = vec![(id(99), vec![])];
        insert(&world, revoking(Power::Edit, other)).await;
        moved_until(&doc, handle, [true, false, false, false]).await;
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
fn an_empty_watermark_retains_nothing() {
    local(async {
        let mut world = World::new().await;
        arrive_cut_history(&world).await;
        grant(&world, Power::Edit).await;
        revoke_retaining(&world, &[]).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, [true, false, false, false]);
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// An author cut off with no revocation of its own (its issuer was revoked: a cascade) fails
/// closed the same way.
#[test]
fn an_author_cut_off_by_a_cascade_has_all_its_changes_withheld() {
    local(async {
        let mut world = World::new().await;
        arrive_cut_history(&world).await;
        let intermediary = id(50);
        // the document delegates Edit to an intermediary, which delegates it to AUTHOR
        Keyline::<future_form::Sendable>::insert(
            &keyline(&world),
            vec![
                signed(delegation(
                    document(),
                    intermediary,
                    document(),
                    Power::Admin,
                )),
                signed(delegation(
                    intermediary,
                    id(AUTHOR),
                    document(),
                    Power::Edit,
                )),
            ],
        )
        .await
        .expect("the delegations are ingested");
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, [true; 4]);

        // the intermediary is revoked, which kills AUTHOR's delegation with it
        let revoke_intermediary = revocation::<Watermarks>(
            document(),
            delegation(document(), intermediary, document(), Power::Admin).digest(),
        );
        insert(&world, revoke_intermediary).await;
        moved_until(&doc, handle, [true, false, false, false]).await;
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// Concurrent revocations combine by intersection: a change must precede the heads of every one.
/// Two grants of AUTHOR (at different powers, so two delegations) are revoked, one retaining
/// `b` and the other `c`, in either order.
#[test]
fn concurrent_revocations_combine_by_intersection() {
    for flip in [false, true] {
        local(async move {
            let mut world = World::new().await;
            let chain = arrive_cut_history(&world).await;
            grant(&world, Power::Edit).await;
            grant(&world, Power::Admin).await;
            let mut revocations = [
                revoking(Power::Edit, [(document(), vec![chain[1].hash()])]),
                revoking(Power::Admin, [(document(), vec![chain[2].hash()])]),
            ];
            if flip {
                revocations.reverse();
            }
            for revocation in revocations {
                insert(&world, revocation).await;
            }
            let doc = world.start(0).await;
            let handle = doc.open().await;
            assert_eq!(
                shown(&doc, handle).await,
                CUT,
                "`c` precedes one watermark and not the other, so it is withheld"
            );
            doc.close(handle);
            drop(doc);
            world.finish().await;
        });
    }
}

/// A re-issued delegation (a re-grant that cites the revocation it is issued past) re-admits what
/// the revocation had withheld, in the Document that withheld it.
#[test]
fn a_regrant_readmits_what_the_watermark_withheld() {
    local(async {
        let mut world = World::new().await;
        let chain = arrive_cut_history(&world).await;
        grant(&world, Power::Edit).await;
        let revocation = revoking(Power::Edit, [(document(), vec![chain[1].hash()])]);
        let regrant = granted(Power::Edit).reissue(revocation.digest());
        insert(&world, revocation).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, CUT);

        Keyline::<future_form::Sendable>::insert(&keyline(&world), vec![signed(regrant)])
            .await
            .expect("the re-grant is ingested");
        moved_until(&doc, handle, [true; 4]).await;
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// Grant, revoke (retaining `b`), re-grant, revoke again (retaining `second_retains`), the re-grant being the
/// delegation `regrant` (cited or not) and the second revocation naming it. Returns what the
/// Document shows of `a` to `d`, whose `c` and `d` the author wrote after the first revocation's
/// watermark.
async fn shown_after_a_second_revocation(
    second_retains: usize,
    also_revoked_at: Option<usize>,
    regrant: impl FnOnce(
        keyline::test_utils::Issued<keyline::delegation::Delegation>,
        &keyline::test_utils::Issued<Revocation<Watermarks>>,
    ) -> keyline::test_utils::Issued<keyline::delegation::Delegation>,
) -> [bool; 4] {
    let mut world = World::new().await;
    let chain = arrive_cut_history(&world).await;
    grant(&world, Power::Edit).await;
    let first = revoking(Power::Edit, [(document(), vec![chain[1].hash()])]);
    let regrant = regrant(granted(Power::Edit), &first);
    // a second revocation of the same delegation, which no heal names
    let also =
        also_revoked_at.map(|at| revoking(Power::Edit, [(document(), vec![chain[at].hash()])]));
    let second = revocation::<Watermarks>(document(), regrant.digest()).retaining(
        [(document(), vec![chain[second_retains].hash().0])]
            .into_iter()
            .map(|(subject, heads)| (subject, heads.into_iter().collect()))
            .collect(),
    );
    insert(&world, first).await;
    if let Some(also) = also {
        insert(&world, also).await;
    }
    Keyline::<future_form::Sendable>::insert(&keyline(&world), vec![signed(regrant)])
        .await
        .expect("the re-grant is ingested");
    insert(&world, second).await;
    let doc = world.start(0).await;
    let handle = doc.open().await;
    let shown = shown(&doc, handle).await;
    doc.close(handle);
    drop(doc);
    world.finish().await;
    shown
}

/// A re-grant that cites the first revocation separates the episodes: the first revocation no
/// longer reaches the author, and the second, whose watermark covers what was written under the
/// second grant, is the only one that judges it. (Through keyhive's own grant path the citation is
/// made by `Keyhive::unrevoked`; the `content::` laws pin that over two real hives.)
#[test]
fn a_regrant_citing_the_first_revocation_keeps_the_second_episode_past_a_second_revocation() {
    let shown = local(shown_after_a_second_revocation(
        3,
        None,
        |regrant, first| regrant.reissue(first.digest()),
    ));
    assert_eq!(shown, [true; 4]);
}

/// Keyline README, "The `citation` Field", rule 3: "When several revocations name the same
/// delegation, any of them serves." The heal cites only the first revocation, and a second
/// revocation of the same delegation (an Admin `revoke_member` re-revokes every delegation to the
/// member, `implementation.md:581`) is answered by it too: it would otherwise cut the author at
/// its older heads and withhold the second episode.
#[test]
fn a_heal_citing_one_revocation_answers_every_revocation_of_that_delegation() {
    let shown = local(shown_after_a_second_revocation(
        3,
        Some(0),
        |regrant, first| regrant.reissue(first.digest()),
    ));
    assert_eq!(shown, [true; 4]);
}

/// The other side of rule 3, the fail-open case it must not open: a heal answers the revocations
/// that came before it, not the one that comes after. The final revocation of the healed
/// delegation is cited by nothing, so it still cuts the author at its own watermark: what the
/// author wrote after it (`d`) is withheld, though the first revocation was healed.
#[test]
fn a_final_revocation_after_a_heal_still_withholds_what_follows_its_watermark() {
    let shown = local(shown_after_a_second_revocation(
        2,
        Some(0),
        |regrant, first| regrant.reissue(first.digest()),
    ));
    assert_eq!(shown, [true, true, true, false]);
}

/// What stays fail-closed: a re-grant that is not a heal of the revoked delegation (another
/// granter or another power, here modelled as a delegation at another power: keyhive's grant path
/// cites only the identical delegation's revocations) leaves both
/// revocations reaching the author, which keyline cannot order, so the second episode is judged
/// by the intersection of the two watermarks and withheld.
#[test]
fn an_uncited_regrant_is_judged_by_both_revocations_and_fails_closed() {
    let shown = local(shown_after_a_second_revocation(3, None, |_, _| {
        granted(Power::Admin)
    }));
    assert_eq!(shown, CUT);
}

/// A delegation to another audience that cites the revocation heals nobody the revocation
/// reached: citations carry no semantics, so anyone may cite anything, and only a re-issue to the
/// audience of the revoked delegation supersedes it. The revocation still cuts the author.
#[test]
fn a_delegation_to_another_audience_citing_a_revocation_does_not_exempt_it() {
    local(async {
        let mut world = World::new().await;
        let chain = arrive_cut_history(&world).await;
        grant(&world, Power::Edit).await;
        let first = revoking(Power::Edit, [(document(), vec![chain[1].hash()])]);
        let bystander =
            delegation(document(), id(AUTHOR + 1), document(), Power::Edit).reissue(first.digest());
        insert(&world, first).await;
        Keyline::<future_form::Sendable>::insert(&keyline(&world), vec![signed(bystander)])
            .await
            .expect("the bystander's delegation is ingested");
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, CUT);
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}
