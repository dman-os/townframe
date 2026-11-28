//! Who may write what a Document shows. A change materializes only if its author has **ever**
//! held `Edit` over the document in the hive's Keyline (`positive_power`, which a revocation
//! never lowers, so the answer does not depend on the order grants and revocations arrive in).
//! Every byte is stored and served as before; the backend leaves the items of any other author
//! out of a read, and automerge holds back the descendants of a change it never received. A
//! keyhive move (a grant ingested) makes a Document read again. What this does not cover: a
//! write by an editor *after* its revocation is still applied (that needs the revocation's
//! `retain` watermark enforced when reading, which is not built).
//!
//! These stay on the fake cipher: they arrive commits signed by arbitrary authors (`[7; 32]`)
//! and hand-write the Keyline grants and revocations that author is judged by, neither of which
//! real keyhive can be made to issue for a key that is not one of its members. What they check
//! is the backend's reading of the Keyline, not decryption.

use std::sync::atomic::Ordering;
use std::time::Duration;

use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::power::Power;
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
async fn arrive_chain(world: &World) {
    let chain = author_chain(&["a", "b", "c"]);
    for (change, author) in chain.iter().zip([WRITER, AUTHOR, WRITER]) {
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

fn document() -> Identifier {
    Identifier::from(doc_key(0))
}

async fn grant(world: &World, power: Power) {
    Keyline::<future_form::Sendable>::insert(
        &SqliteKeyline::<(), Database>::new(world.db.clone()),
        vec![signed(delegation(
            document(),
            id(AUTHOR),
            document(),
            power,
        ))],
    )
    .await
    .expect("the grant is ingested");
}

/// Revoke the `Edit` grant of [`AUTHOR`].
async fn revoke(world: &World) {
    let granted = delegation(document(), id(AUTHOR), document(), Power::Edit);
    Keyline::<future_form::Sendable>::insert(
        &SqliteKeyline::<(), Database>::new(world.db.clone()),
        vec![signed(revocation::<()>(document(), granted.digest()))],
    )
    .await
    .expect("the revocation is ingested");
}

/// What the Document shows of `a`, `b` and `c`.
async fn shown(doc: &DocumentHandle<Out>, handle: Handle) -> [bool; 3] {
    let mut shown = [false; 3];
    for (slot, key) in shown.iter_mut().zip(["a", "b", "c"]) {
        *slot = doc.read(handle, get(key)).await.unwrap().is_some();
    }
    shown
}

/// Tell the Document the keyhive moved, as the Hub does when a grant is ingested, and wait for
/// it to show `expected`.
async fn moved_until(doc: &DocumentHandle<Out>, handle: Handle, expected: [bool; 3]) {
    doc.send(Input::Notice(Notice {
        readable: Some(true),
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
/// the change and its descendants. A revocation afterwards does not unapply them, in this
/// Document or in one hydrated afresh.
#[test]
fn a_later_grant_applies_them_and_a_later_revocation_does_not_unapply() {
    local(async {
        let mut world = World::new().await;
        arrive_chain(&world).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(shown(&doc, handle).await, [true, false, false]);

        grant(&world, Power::Edit).await;
        moved_until(&doc, handle, [true, true, true]).await;

        revoke(&world).await;
        doc.send(Input::Notice(Notice {
            readable: Some(true),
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
