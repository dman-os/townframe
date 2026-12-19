//! The part rows follow the readers of the named documents, and a locked operation works out only
//! the documents it can have changed. A document it wrongly skips keeps stale rows, which is an
//! access-control bug, so this holds the affected-only path against the readers of every named
//! document, which is what working out all of them would have written, after every step of a
//! generated history over documents, nested groups and principals.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use nonempty::nonempty;
use proptest::collection::vec;
use proptest::prelude::*;

use super::world::DOC;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::e2e::local;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::LockedError;
use crate::keyhive_driver::Membership;

const SOURCE: u64 = 7;
/// Documents, groups and principals of the universe.
const DOCS: usize = 3;
const GROUPS: usize = 2;
const PEOPLE: usize = 2;

/// One step: who acts (the founder, whose events reach us by ingest, or us), whether it adds or
/// revokes, whom it names (a principal or a group) and the resource it is about (a document or a
/// group).
#[derive(Debug, Clone)]
struct Step {
    founder: bool,
    add: bool,
    who: usize,
    resource: usize,
    retain_others: bool,
}

fn step() -> impl Strategy<Value = Step> {
    (
        any::<bool>(),
        any::<bool>(),
        0..PEOPLE + GROUPS,
        0..DOCS + GROUPS,
        any::<bool>(),
    )
        .prop_map(|(founder, add, who, resource, retain_others)| Step {
            founder,
            add,
            who,
            resource,
            retain_others,
        })
}

async fn run(steps: Vec<Step>) {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let founder = &scene.founder;
    let us = world.identifier();

    // The universe: the scene's document and more, groups, and principals the founder and we
    // both know. We are an admin of everything, so the founder's events about it reach us.
    let mut docs = vec![scene.doc];
    for _ in 1..DOCS {
        let doc = founder
            .generate_doc(vec![], nonempty![[0; 32]])
            .await
            .unwrap();
        founder.add_member(us, doc, Power::Admin).await.unwrap();
        docs.push(doc);
    }
    let mut groups = Vec::new();
    for _ in 0..GROUPS {
        let group = founder.generate_group(vec![]).await.unwrap();
        founder
            .add_member(us, MemberedId::GroupId(group), Power::Admin)
            .await
            .unwrap();
        groups.push(group);
    }
    let mut people = Vec::new();
    let mut intros = Vec::new();
    for _ in 0..PEOPLE {
        let person = peer().await;
        for op in &person.identity().await.prekey_ops {
            founder.receive_prekey_op(op).await.unwrap();
        }
        intros.extend(introduction(&person).await);
        people.push(person);
    }
    let whos: Vec<Identifier> = people
        .iter()
        .map(|person| person.id().into())
        .chain(groups.iter().map(|group| Identifier::from(*group)))
        .collect();
    let resources: Vec<MemberedId> = docs
        .iter()
        .map(|doc| MemberedId::DocumentId(*doc))
        .chain(groups.iter().map(|group| MemberedId::GroupId(*group)))
        .collect();
    let named: BTreeMap<u64, DocumentId> = docs
        .iter()
        .enumerate()
        .map(|(index, doc)| (DOC + index as u64, *doc))
        .collect();

    driven(&world, quick(), async |handle, _| {
        for (name, doc) in &named {
            handle.name_doc(*name, *doc).await;
        }
        // the founder's events so far, and the principals' prekeys
        let mut known = BTreeSet::new();
        let mut sync = async |handle: &super::world::Mine| {
            let fresh: Vec<StaticEvent<_>> = founder
                .events_for_agent(us)
                .await
                .unwrap()
                .into_iter()
                .filter(|(digest, _)| known.insert(*digest))
                .map(|(_, event)| StaticEvent::from(event))
                .collect();
            if !fresh.is_empty() {
                handle.ingest(SOURCE, &fresh).await.unwrap();
            }
        };
        handle.ingest(SOURCE, &intros).await.unwrap();
        sync(&handle).await;

        let mut cursor = 0;
        let mut feed: BTreeMap<DocumentId, BTreeMap<Identifier, Power>> = BTreeMap::new();
        for (at, step) in steps.iter().enumerate() {
            let who = whos[step.who];
            let resource = resources[step.resource];
            if step.founder {
                // a step keyhive refuses (a duplicate, a cycle, no standing) changes nothing
                let _outcome: Result<(), ()> = if step.add {
                    founder
                        .add_member(who, resource, Power::Read)
                        .await
                        .map(|_| ())
                        .map_err(|_| ())
                } else {
                    founder
                        .revoke_member(who, step.retain_others, resource)
                        .await
                        .map(|_| ())
                        .map_err(|_| ())
                };
                sync(&handle).await;
            } else {
                let change = if step.add {
                    Membership::Add {
                        who,
                        resource,
                        can: Power::Read,
                    }
                } else {
                    Membership::Revoke {
                        who,
                        resource,
                        retain_others: step.retain_others,
                    }
                };
                match handle.membership(change).await {
                    Ok(()) | Err(LockedError::Refused) => {}
                    Err(error) => panic!("step {at} {step:?}: {error:?}"),
                }
            }

            let expected = world.hive.readers(named.values().copied()).await.unwrap();
            let written = world.hive.written_readers.lock().unwrap().clone();
            for (doc, readers) in expected {
                assert_eq!(
                    written.get(&doc).cloned().unwrap_or_default(),
                    readers,
                    "step {at} {step:?}: the rows written for a document disagree with its readers"
                );
            }

            // and the access feed, walked from a consumer's cursor, ends at who stands over each
            // document with what power
            let (deltas, next) = super::access_feed::walk(&world, cursor).await;
            cursor = next;
            for delta in deltas {
                feed.insert(DocumentId::from(delta.subject), delta.agents);
            }
            let standing = world.hive.standing(named.values().copied()).await.unwrap();
            for (doc, agents) in standing {
                assert_eq!(
                    feed.get(&doc).cloned().unwrap_or_default(),
                    agents,
                    "step {at} {step:?}: the access feed disagrees with who stands over a document"
                );
            }
        }
    })
    .await;
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 8, ..ProptestConfig::default() })]

    #[test]
    fn the_rows_follow_the_readers_of_every_named_document_after_every_step(
        steps in vec(step(), 1..10),
    ) {
        local(run(steps));
    }
}
