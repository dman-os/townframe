//! The access feed ([`crate::access_feed`]): what an admission writes of it, that it commits with
//! the admission or not at all, that a consumer's own cursor walks it exactly once across a
//! restart, and that no principal is served it.

use std::collections::BTreeMap;

use big_automata::PeerKey;
use big_automata::part_store::LogKey;
use big_automata::part_store::PartStoreRead;
use big_automata::part_store::PartStoreServe;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::Rev;
use big_automata::rev::RevSource;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::world::DOC;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::access_feed::AccessDelta;
use crate::access_feed::access_key;
use crate::access_feed::access_part;
use crate::access_feed::access_selector;
use crate::access_feed::access_subject;
use crate::executor::suite::dump;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::LockedError;
use crate::keyhive_driver::Membership;
use sqlite_rs::SqliteDb;

const SOURCE: u64 = 7;

/// What a consumer does with the feed: read the member rows past its own cursor and decode the
/// payloads. Returns the deltas in revision order and the cursor to persist (`through`).
async fn walk<D: SqliteDb>(world: &World<D>, after: Rev) -> (Vec<AccessDelta>, Rev) {
    let until = RevSource::latest_rev(&world.parts).await.unwrap();
    if until <= after {
        return (Vec::new(), after);
    }
    let mut page = Page::default();
    let limits = Limits {
        max_entries: std::num::NonZeroUsize::new(64).unwrap(),
        max_bytes: None,
    };
    world
        .parts
        .read(&access_selector(), after, until, limits, &mut page)
        .await
        .unwrap();
    let objects: Vec<_> = page
        .entries
        .iter()
        .map(|entry| {
            let LogKey::Member { obj, part } = &entry.key else {
                panic!("the feed's selector is member rows only");
            };
            assert_eq!(part, &access_part());
            obj.clone()
        })
        .collect();
    let states = world.parts.obj_states(&objects).await.unwrap();
    let deltas = objects
        .iter()
        .zip(states)
        .map(|(obj, state)| {
            let (payload, _) = state.expect("a live member has a payload").content.unwrap();
            let delta = AccessDelta::from_payload(&payload);
            assert_eq!(Some(delta.subject), access_subject(obj));
            delta
        })
        .collect();
    (deltas, page.through)
}

/// The deltas of `subject` among `deltas`, as principal -> power maps.
fn of(deltas: &[AccessDelta], subject: Identifier) -> Vec<BTreeMap<Identifier, Power>> {
    deltas
        .iter()
        .filter(|delta| delta.subject == subject)
        .map(|delta| delta.agents.clone())
        .collect()
}

/// A grant, a revoke and a regrant each leave the subject's whole access set as the entry, and a
/// consumer that walks with its own cursor, across a restart of the hive, sees each exactly once.
#[tokio::test]
async fn a_grant_a_revoke_and_a_regrant_are_each_delivered_once_across_a_restart() {
    let mut world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let (subject, us, them) = (Identifier::from(doc), world.identifier(), third.id().into());
    let grant = |can| Membership::Add {
        who: them,
        resource: MemberedId::DocumentId(doc),
        can,
    };
    let revoke = Membership::Revoke {
        who: them,
        resource: MemberedId::DocumentId(doc),
        retain_others: false,
    };

    // the first walk: the founder's events made us an admin, and that is an entry
    let mut seen = Vec::new();
    let cursor = driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        handle.ingest(SOURCE, &events).await.unwrap();
        handle.ingest(SOURCE, &intro).await.unwrap();
        let (deltas, cursor) = walk(&world, 0).await;
        seen.extend(deltas);
        // a grant
        handle.membership(grant(Power::Read)).await.unwrap();
        let (deltas, cursor) = walk(&world, cursor).await;
        assert_eq!(
            of(&deltas, subject).len(),
            1,
            "one entry for one admission: {deltas:?}"
        );
        seen.extend(deltas);
        cursor
    })
    .await
    .0;

    // the hive restarts; the consumer resumes from the cursor it persisted and meets nothing twice
    world.restart().await;
    let cursor = driven(&world, quick(), async |handle, _| {
        let (deltas, cursor) = walk(&world, cursor).await;
        assert!(deltas.is_empty(), "nothing is delivered twice: {deltas:?}");
        handle.name_doc(DOC, doc).await;
        // a revoke, then a regrant at another level
        handle.membership(revoke).await.unwrap();
        let (deltas, cursor) = walk(&world, cursor).await;
        assert_eq!(of(&deltas, subject).len(), 1);
        seen.extend(deltas);
        handle.membership(grant(Power::Edit)).await.unwrap();
        let (deltas, cursor) = walk(&world, cursor).await;
        assert_eq!(of(&deltas, subject).len(), 1);
        seen.extend(deltas);
        // a walk past the end finds nothing
        assert_eq!(walk(&world, cursor).await, (Vec::new(), cursor));
        cursor
    })
    .await
    .0;
    assert!(cursor > 0);

    let history: Vec<Option<Power>> = of(&seen, subject)
        .iter()
        .map(|agents| agents.get(&them).copied())
        .collect();
    assert_eq!(
        history,
        [None, Some(Power::Read), None, Some(Power::Edit)],
        "the entries follow the grant, the revoke and the regrant"
    );
    for agents in of(&seen, subject) {
        assert_eq!(
            agents.get(&us),
            Some(&Power::Admin),
            "an entry is the whole set, not a diff"
        );
    }
}

/// A run that is refused after everything it writes has been written (certificates, part rows and
/// feed entries) leaves no entry, and the same change committed afterwards writes it.
#[tokio::test]
async fn a_refused_admission_leaves_no_entry_and_a_committed_one_leaves_it() {
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let (subject, them) = (Identifier::from(doc), Identifier::from(third.id()));
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        handle.ingest(SOURCE, &events).await.unwrap();
        handle.ingest(SOURCE, &intro).await.unwrap();
        let (_, cursor) = walk(&world, 0).await;
        let before = dump(&world.db).await;
        let add = Membership::Add {
            who: them,
            resource: MemberedId::DocumentId(doc),
            can: Power::Read,
        };

        world
            .hive
            .refuse_runs
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(handle.membership(add).await, Err(LockedError::Refused));
        world
            .hive
            .refuse_runs
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(
            dump(&world.db).await == before,
            "a refused run left no row, entries included"
        );
        assert_eq!(walk(&world, cursor).await, (Vec::new(), cursor));

        handle.membership(add).await.unwrap();
        let (deltas, _) = walk(&world, cursor).await;
        assert_eq!(
            of(&deltas, subject).last().and_then(|set| set.get(&them)),
            Some(&Power::Read)
        );
    })
    .await;
}

/// Nobody is served the feed: not its part, not an entry's object, whoever asks (the keyhive
/// principal that stands over the subject included), because nobody is granted the part.
#[tokio::test]
async fn no_principal_is_served_the_feed() {
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        handle.ingest(SOURCE, &events).await.unwrap();
    })
    .await;
    let entry = access_key(Identifier::from(doc));
    assert!(
        world
            .parts
            .obj_states(std::slice::from_ref(&entry))
            .await
            .unwrap()[0]
            .is_some(),
        "the control: the feed has an entry"
    );
    for who in [world.identifier(), Identifier::from(doc)] {
        let asker = PeerKey::new(&who.to_bytes());
        let summaries = world
            .parts
            .part_summaries(&asker, &[(access_part(), 0)])
            .await
            .unwrap();
        assert_eq!(summaries, [None], "the part is unknown to {who}");
        let states = world
            .parts
            .readable_obj_states(&asker, std::slice::from_ref(&entry))
            .await
            .unwrap();
        assert_eq!(states, [None], "the entry is unreadable to {who}");
    }
}
