//! The access feed ([`crate::access_feed`]): what an admission writes of it, that it commits with
//! the admission or not at all, that a consumer's own cursor walks it exactly once across a
//! restart, and that no principal is served it.

use std::collections::BTreeMap;

use big_automata::PeerKey;
use big_automata::part_store::LogKey;
use big_automata::part_store::PartStoreRead;
use big_automata::part_store::PartStoreServe;
use big_automata::part_store::PartStoreWrite;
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
use super::world::started;
use crate::access_feed::AccessDelta;
use crate::access_feed::SubjectKind;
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
pub(super) async fn walk<D: SqliteDb>(world: &World<D>, after: Rev) -> (Vec<AccessDelta>, Rev) {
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

/// A group that governs a document the operation does not name (nobody named it to the driver:
/// it is not one of the hive's registered documents) changes who reads that document when a
/// principal joins the group. The principal's group-part rows for the document, and the
/// document's feed entry, follow: both are written in the transaction of the operation that
/// added the principal, from the group's closure and not from the names the driver was given.
#[tokio::test]
async fn a_membership_of_a_group_moves_the_unnamed_documents_the_group_governs() {
    let world = World::on(fresh_db().await).await;
    let Scene { founder, doc, .. } = world.founded().await;
    let group = founder.generate_group(vec![]).await.unwrap();
    founder
        .add_member(world.identifier(), MemberedId::GroupId(group), Power::Admin)
        .await
        .unwrap();
    // the group governs the document: whoever joins it reads the document
    founder
        .add_member(Identifier::from(group), doc, Power::Read)
        .await
        .unwrap();
    let third = peer().await;
    let intro = introduction(&third).await;
    let (them, subject) = (Identifier::from(third.id()), Identifier::from(doc));
    let events: Vec<_> = founder
        .events_for_agent(world.identifier())
        .await
        .unwrap()
        .into_values()
        .map(keyhive_core::event::static_event::StaticEvent::from)
        .collect();
    let object = (super::world::partitions().object)(doc);
    driven(&world, quick(), async |handle, _| {
        // the document is never named to the driver; its tree object has a payload (the
        // sedimentree's heads), which is what makes its part rows live
        handle.ingest(SOURCE, &events).await.unwrap();
        handle.ingest(SOURCE, &intro).await.unwrap();
        let mut tx = world.parts.begin().await.unwrap();
        world
            .parts
            .set_payloads(&mut tx, vec![(object.clone(), serde_json::json!({}))])
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let (_, cursor) = walk(&world, 0).await;

        handle
            .membership(Membership::Add {
                who: them,
                resource: MemberedId::GroupId(group),
                can: Power::Read,
            })
            .await
            .unwrap();

        let parts = world
            .parts
            .obj_states(std::slice::from_ref(&object))
            .await
            .unwrap()
            .remove(0)
            .expect("the document's object has a payload")
            .parts;
        assert!(
            parts.contains(&(super::world::partitions().part)(them)),
            "the new member of the group reads the document: its object joins their part"
        );
        let (deltas, _) = walk(&world, cursor).await;
        assert_eq!(
            of(&deltas, subject).last().and_then(|set| set.get(&them)),
            Some(&Power::Read),
            "the feed names the new reader of the document the operation never named: {deltas:?}"
        );
        let kind = |of: Identifier| {
            deltas
                .iter()
                .rfind(|delta| delta.subject == of)
                .map(|delta| delta.kind)
        };
        assert_eq!(kind(subject), Some(SubjectKind::Document));
        assert_eq!(kind(Identifier::from(group)), Some(SubjectKind::Group));
    })
    .await;
}

/// A founding, of a group or of a document, writes the entry with its founder's standing (and its
/// members') in the founding transaction, so a consumer hears of a subject from the start and not
/// from its first membership change.
#[tokio::test]
async fn a_founding_writes_the_entry_of_what_it_founds() {
    let world = World::on(fresh_db().await).await;
    let third = peer().await;
    let them = Identifier::from(third.id());
    let us = world.identifier();
    started(&world, async |handle, _| {
        handle
            .receive_contact_card(1, &third.get_existing_contact_card().await)
            .await
            .unwrap();
        let group = handle
            .found_group(&crate::keyhive_driver::Founding {
                coparents: vec![],
                members: vec![(third.id().into(), Power::Edit)],
            })
            .await
            .unwrap();
        let doc = super::world::found(&handle).await;
        let (deltas, _) = walk(&world, 0).await;
        let entry = |of: Identifier| deltas.iter().rfind(|delta| delta.subject == of).unwrap();
        let group = entry(Identifier::from(group));
        assert_eq!(group.kind, SubjectKind::Group);
        assert_eq!(group.agents.get(&us), Some(&Power::Admin));
        assert_eq!(group.agents.get(&them), Some(&Power::Edit));
        let doc = entry(Identifier::from(doc));
        assert_eq!(doc.kind, SubjectKind::Document);
        assert_eq!(doc.agents.get(&us), Some(&Power::Admin));
    })
    .await;
}

/// A document whose delegations reach the store before its CGKA operations is first written as a
/// group (the store knows no key epoch for it) and is rewritten as a document, with the set it
/// already had, by the admission that brings its first operation.
#[tokio::test]
async fn a_subject_is_rewritten_as_a_document_when_its_first_operation_lands() {
    use keyhive_core::event::static_event::StaticEvent;
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let (operations, delegations): (Vec<_>, Vec<_>) = events
        .into_iter()
        .partition(|event| matches!(event, StaticEvent::CgkaOperation(_)));
    assert!(!operations.is_empty() && !delegations.is_empty());
    let subject = Identifier::from(doc);
    driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &delegations).await.unwrap();
        let (deltas, cursor) = walk(&world, 0).await;
        let first = deltas.iter().rfind(|delta| delta.subject == subject);
        assert_eq!(first.map(|delta| delta.kind), Some(SubjectKind::Group));

        handle.ingest(SOURCE, &operations).await.unwrap();
        let (deltas, _) = walk(&world, cursor).await;
        let flipped = deltas.iter().rfind(|delta| delta.subject == subject);
        assert_eq!(flipped.map(|delta| delta.kind), Some(SubjectKind::Document));
        assert_eq!(
            flipped.map(|delta| delta.agents.clone()),
            first.map(|delta| delta.agents.clone()),
            "only the kind changed"
        );
    })
    .await;
}
