//! A **driver-level** test of law 12, not an end-to-end one: it needs a commit whose fate nobody
//! learned, which only the fault-injecting backend of the driver harness
//! ([`HubWorld`](crate::tests::hub_driver::HubWorld), a real Hub driver over a real Document
//! driver and SQLite, with the keyhive boundary faked) can produce. The facade's end-to-end tests
//! cover the normal case, which needs no fault.

use std::time::Duration;

use automerge::ActorId;

use super::ActorBase;
use super::driver::Config;
use crate::document::ReadOp;
use crate::executor::suite::fixture_individual;
use crate::tests::Fail;
use crate::tests::Out;
use crate::tests::hub_driver::HubWorld;
use crate::tests::local;
use crate::tests::put;

fn base(doc: u64) -> ActorId {
    let mut bytes = vec![0x4e; 32];
    bytes.extend([doc as u8; super::ACTOR_TAG]);
    ActorId::from(bytes)
}

/// The actor of every change of the document, oldest first, as hex joined by commas.
fn actors() -> ReadOp<Out> {
    Box::new(|doc| {
        Some(
            doc.get_changes(&[])
                .iter()
                .map(|change| change.actor_id().to_hex_string())
                .collect::<Vec<_>>()
                .join(","),
        )
    })
}

fn parse(seen: Out) -> Vec<Vec<u8>> {
    seen.expect("a list")
        .split(',')
        .map(|hex| ActorId::try_from(hex).unwrap().to_bytes().to_vec())
        .collect()
}

#[test]
fn after_a_commit_of_unknown_outcome_the_document_writes_under_a_derived_actor_that_a_later_machine_keeps()
 {
    local(async {
        let mut config = Config::default();
        config.document.machine.idle_ttl = Duration::from_millis(30);
        config.hub.actor_base = Some(ActorBase::new(|doc, _by| base(doc)));
        let world = HubWorld::real(config, &[0]).await;
        world.enroll(0).await;

        let held = world.hub.open(0).await.unwrap();
        let document = held.document();
        let handle = document.open().await;
        document
            .write(handle, fixture_individual(), put("a", "1"))
            .await
            .unwrap();
        // this one lands, and the backend reports a failure: nobody learns that it landed
        world.backend.fail_next(Fail::After);
        document
            .write(handle, fixture_individual(), put("b", "2"))
            .await
            .expect_err("reported failed");
        document
            .write(handle, fixture_individual(), put("c", "3"))
            .await
            .unwrap();
        let seen = parse(document.read(handle, actors()).await.unwrap());
        let [first, undecided, after] = &seen[..] else {
            panic!("three changes: {seen:?}")
        };
        let base = base(0).to_bytes().to_vec();
        assert_eq!(first, &base, "the normal case reuses the base");
        assert_eq!(undecided, &base, "the undecided commit landed under it");
        assert_ne!(after, &base, "the next change is under another actor");
        assert_eq!(after.len(), base.len());
        let claim = base.len() - super::ACTOR_TAG;
        assert_eq!(
            after[..claim],
            base[..claim],
            "which keeps the embedder's claim"
        );

        // a machine that starts after this one keeps the derived actor: the undecided commit
        // could still have landed under the base
        document.close(handle);
        drop(held);
        world.stopped(0).await;
        let held = world.hub.open(0).await.unwrap();
        let document = held.document();
        let handle = document.open().await;
        document
            .write(handle, fixture_individual(), put("d", "4"))
            .await
            .unwrap();
        let seen = parse(document.read(handle, actors()).await.unwrap());
        assert_eq!(seen.len(), 4);
        assert_eq!(&seen[3], after);

        document.close(handle);
        drop(held);
        world.finish().await;
    });
}
