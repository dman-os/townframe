//! The write API of a document handle, driven the way big_cabinet would drive it: through
//! [`HubHandle`] and the [`DocumentHandle`] it hands out, over real SQLite and the real keyhive
//! driver. Nothing here reaches into a machine, a driver's inputs or a stored row; what is not
//! the public surface is the fixture's (see the "fixture" notes on [`Real`]).
//!
//! Covered: the actor the embedder claims a prefix of ([`Config::actor_prefix`]), a write at
//! chosen heads ([`Edit::at`]), the commit message ([`Edit::commit_with`]), a closure's typed
//! failure ([`OpError::Typed`]), keyhive's refusal ([`Rejected::Denied`], [`PlanError::Denied`])
//! and the availability of a document ([`HubHandle::availability`], [`HubHandle::ready`]).

use std::time::Duration;

use automerge::ChangeHash;
use automerge::transaction::CommitOptions;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use tokio::sync::oneshot;

use super::hub_driver::HubWorld;
use super::hub_driver::TestCatalog;
use super::*;
use crate::coordinator::PlanError;
use crate::document::OpError;
use crate::document::Rejected;
use crate::document::Work;
use crate::hub::Availability;
use crate::hub::driver::Config;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::Notice;
use crate::keyhive_driver::tests::keys::joined;
use crate::keyhive_driver::tests::world::DOC;
use crate::keyhive_driver::tests::world::Scene;
use crate::keyhive_driver::tests::world::World as KeyhiveWorld;
use crate::keyhive_driver::tests::world::quick;

/// The session the founder's events arrive from.
const SOURCE: u64 = 7;

/// A hive whose Hub, Documents and Write coordinator run over the real keyhive driver (as their
/// cipher) and a real SQLite database, with this node an admin of the one document, `DOC`.
///
/// The fixture is what is not yet public API, and is the facade's to-do list: the Catalog and
/// Directory are the test's ([`TestCatalog`](super::hub_driver::TestCatalog) says everything is
/// readable; no production one exists on this branch), the document's object is enrolled by a
/// hand-written row ([`HubWorld::enroll`]), the keyhive driver is attached by hand and its
/// notices are forwarded to the Hub by a task the test owns, and the founder is a second keyhive
/// whose events the test ingests.
struct Real {
    world: HubWorld<Handle>,
    handle: Handle,
    scene: Scene,
    us: Identifier,
    known: BTreeSet<[u8; 32]>,
    stop_pump: oneshot::Sender<()>,
    pump: tokio::task::JoinHandle<async_channel::Receiver<Notice>>,
    keyhive_loop: tokio::task::JoinHandle<Exit>,
}

impl Real {
    async fn start(config: Config) -> Self {
        let keyhive = KeyhiveWorld::on(fresh_db().await).await;
        let scene = keyhive.founded().await;
        let us = keyhive.identifier();
        let (handle, notices, keyhive_loop) = Handle::attach(
            quick(),
            Arc::new(web_time::Instant::now),
            Arc::clone(&keyhive.hive),
        );
        let keyhive_loop = tokio::task::spawn_local(keyhive_loop);
        joined(&handle, &scene).await;
        let known = scene
            .founder
            .events_for_agent(us)
            .await
            .unwrap()
            .into_keys()
            .map(|digest| digest.into())
            .collect();

        let rig = Arc::new(Rig::on(keyhive.db.clone()).await);
        let world: HubWorld<Handle> = HubWorld::with(
            keyhive.db.clone(),
            rig,
            config,
            Arc::new(handle.clone()),
            Arc::new(TestCatalog::default()),
            TestDirectory::of([(DOC as u8, scene.doc)]),
        )
        .await;
        // The composition's one forwarding task: what the keyhive driver tells the hub goes to
        // the Hub driver.
        let (stop_pump, stopped) = oneshot::channel::<()>();
        let pump = tokio::task::spawn_local({
            let hub = world.hub.clone();
            async move {
                let mut stopped = stopped;
                loop {
                    tokio::select! {
                        notice = notices.recv() => match notice.expect("the keyhive driver outlives the pump") {
                            Notice::EpochMoved { docs } => hub.epoch_moved(docs),
                            Notice::Notify { .. } => unreachable!("no session is open"),
                        },
                        _ = &mut stopped => break notices,
                    }
                }
            }
        });
        world.enroll(DOC as u8).await;
        Self {
            world,
            handle,
            scene,
            us,
            known,
            stop_pump,
            pump,
            keyhive_loop,
        }
    }

    /// Shutdown runs the other way round from construction: the pump first, then the Hub, then
    /// the keyhive driver.
    async fn finish(self) {
        self.stop_pump.send(()).unwrap();
        let notices = self.pump.await.unwrap();
        drop(self.world.finish_loops().await);
        drop(self.handle);
        assert!(matches!(self.keyhive_loop.await.unwrap(), Exit::Closed));
        drop(notices);
    }

    /// The founder takes our standing on the document away, and we are told.
    async fn founder_revokes_us(&mut self) {
        self.scene
            .founder
            .revoke_member(self.us, false, MemberedId::DocumentId(self.scene.doc))
            .await
            .expect("the founder revokes us");
        let fresh: Vec<StaticEvent<_>> = self
            .scene
            .founder
            .events_for_agent(self.us)
            .await
            .unwrap()
            .into_iter()
            .filter(|(digest, _)| self.known.insert((*digest).into()))
            .map(|(_, event)| StaticEvent::from(event))
            .collect();
        assert!(!fresh.is_empty(), "the revocation made events for us");
        self.handle.ingest(SOURCE, &fresh).await.unwrap();
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The document's heads, as hex joined by commas.
fn heads() -> ReadOp<Out> {
    Box::new(|doc| {
        Some(
            doc.get_heads()
                .iter()
                .map(|head| hex(&head.0))
                .collect::<Vec<_>>()
                .join(","),
        )
    })
}

fn parse(heads: &str) -> Vec<ChangeHash> {
    heads
        .split(',')
        .filter(|head| !head.is_empty())
        .map(|head| {
            let mut bytes = [0u8; 32];
            for (at, byte) in bytes.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&head[2 * at..2 * at + 2], 16).expect("hex");
            }
            ChangeHash(bytes)
        })
        .collect()
}

/// The actor of every change, oldest first, as hex joined by commas.
fn actors() -> ReadOp<Out> {
    Box::new(|doc| {
        Some(
            doc.get_changes(&[])
                .iter()
                .map(|change| hex(change.actor_id().to_bytes()))
                .collect::<Vec<_>>()
                .join(","),
        )
    })
}

/// The dependencies of the change committed with `message`, as hex joined by commas.
fn deps_of(message: &'static str) -> ReadOp<Out> {
    Box::new(move |doc| {
        let change = doc
            .get_changes(&[])
            .into_iter()
            .find(|change| change.message() == Some(message))
            .expect("a change with the message");
        Some(
            change
                .deps()
                .iter()
                .map(|dep| hex(&dep.0))
                .collect::<Vec<_>>()
                .join(","),
        )
    })
}

fn quick_ttl() -> Config {
    let mut config = Config::default();
    config.document.machine.idle_ttl = Duration::from_millis(30);
    config
}

fn text(out: Result<Out, Rejected<Out>>) -> String {
    out.expect("the read is answered").expect("a text")
}

#[test]
fn every_actor_starts_with_the_embedders_prefix_and_no_two_machines_share_one() {
    local(async {
        let mut config = quick_ttl();
        config.hub.actor_prefix = vec![0xca, 0xb1, 0x7e];
        let real = Real::start(config).await;
        let hub = real.world.hub.clone();

        // two machines of one document, each writing once
        for (n, key) in ["a", "b"].into_iter().enumerate() {
            let held = hub.open(DOC).await.unwrap();
            let handle = held.document().open().await;
            held.document()
                .write(handle, put(key, "v"))
                .await
                .expect("the write commits");
            held.document().close(handle);
            drop(held);
            real.world.stopped(n).await;
        }

        let held = hub.open(DOC).await.unwrap();
        let handle = held.document().open().await;
        let seen = text(held.document().read(handle, actors()).await);
        let actors: Vec<&str> = seen.split(',').collect();
        assert_eq!(actors.len(), 2);
        for actor in &actors {
            assert!(actor.starts_with("cab17e"), "the actor carries the prefix");
            assert_eq!(actor.len(), 2 * (3 + crate::hub::ACTOR_SUFFIX));
        }
        assert_ne!(
            actors[0], actors[1],
            "a new machine writes under a new actor"
        );

        held.document().close(handle);
        drop(held);
        drop(hub);
        real.finish().await;
    });
}

#[test]
fn a_write_at_heads_is_built_on_them_with_its_message_and_unheld_heads_are_refused() {
    local(async {
        let real = Real::start(quick_ttl()).await;
        let hub = real.world.hub.clone();
        let held = hub.open(DOC).await.unwrap();
        let document = held.document();
        let handle = document.open().await;

        document.write(handle, put("a", "1")).await.unwrap();
        let first = text(document.read(handle, heads()).await);
        document.write(handle, put("b", "2")).await.unwrap();

        // a branch off the first write, with a message: it lands beside the second
        document
            .write(
                handle,
                put("c", "3")
                    .at(parse(&first))
                    .commit_with(CommitOptions::default().with_message("branch")),
            )
            .await
            .expect("heads the document holds");
        assert_eq!(
            text(document.read(handle, heads()).await)
                .split(',')
                .count(),
            2,
            "two branches"
        );
        assert_eq!(text(document.read(handle, deps_of("branch")).await), first);

        // heads the document does not hold: refused, and the next write runs
        let unheld = ChangeHash([0xee; 32]);
        let refused = document
            .write(handle, put("d", "4").at(vec![unheld]))
            .await
            .expect_err("unheld heads");
        assert_eq!(refused, Rejected::UnknownHeads(vec![unheld]));
        document.write(handle, put("e", "5")).await.unwrap();

        // a machine that starts afterwards hydrates the branch and its message from storage
        document.close(handle);
        drop(held);
        real.world.stopped(0).await;
        let held = hub.open(DOC).await.unwrap();
        let handle = held.document().open().await;
        assert_eq!(
            text(held.document().read(handle, deps_of("branch")).await),
            first,
            "the message and the dependencies survived encryption, commit and decryption"
        );
        for key in ["a", "b", "c", "e"] {
            assert!(
                held.document()
                    .read(handle, get(key))
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        assert!(
            held.document()
                .read(handle, get("d"))
                .await
                .unwrap()
                .is_none()
        );

        held.document().close(handle);
        drop(held);
        drop(hub);
        real.finish().await;
    });
}

#[test]
fn a_closure_that_fails_with_a_typed_error_gets_it_back_intact_and_leaves_nothing() {
    local(async {
        let real = Real::start(quick_ttl()).await;
        let hub = real.world.hub.clone();
        let held = hub.open(DOC).await.unwrap();
        let document = held.document();
        let handle = document.open().await;

        let refused = document
            .write(
                handle,
                Edit::new(|tx| {
                    tx.put(ROOT, "k", "never")?;
                    Err(OpError::Typed(Some("no k".to_owned())))
                }),
            )
            .await
            .expect_err("the closure refuses");
        assert_eq!(refused, Rejected::Aborted(Some("no k".to_owned())));
        assert!(
            document.read(handle, get("k")).await.unwrap().is_none(),
            "what the closure made before it failed is rolled back"
        );

        // an automerge error is an `Op` failure, and the document writes on
        let bad = document
            .write(
                handle,
                Edit::new(|tx| {
                    tx.insert(ROOT, 0, 1_i64)?;
                    Ok(None)
                }),
            )
            .await
            .expect_err("an insert into a map");
        assert!(matches!(bad, Rejected::Op(_)), "{bad:?}");
        document.write(handle, put("k", "v")).await.unwrap();

        document.close(handle);
        drop(held);
        drop(hub);
        real.finish().await;
    });
}

#[test]
fn a_write_keyhive_refuses_is_denied_alone_and_in_a_plan_and_leaves_nothing() {
    local(async {
        let mut real = Real::start(quick_ttl()).await;
        let hub = real.world.hub.clone();
        let held = hub.open(DOC).await.unwrap();
        let document = held.document();
        let handle = document.open().await;
        document.write(handle, put("before", "1")).await.unwrap();

        real.founder_revokes_us().await;

        let denied = document
            .write(handle, put("k", "v"))
            .await
            .expect_err("keyhive refuses the writer");
        assert_eq!(denied, Rejected::Denied);
        assert!(document.read(handle, get("k")).await.unwrap().is_none());

        let answer = hub
            .submit(vec![(DOC, Work::Op(put("p", "v")))])
            .await
            .unwrap();
        assert_eq!(answer, Err(PlanError::Denied { doc: DOC }));
        assert!(document.read(handle, get("p")).await.unwrap().is_none());
        assert!(
            document
                .read(handle, get("before"))
                .await
                .unwrap()
                .is_some()
        );

        document.close(handle);
        drop(held);
        drop(hub);
        real.finish().await;
    });
}

#[test]
fn availability_follows_a_document_from_missing_to_ready() {
    local(async {
        let real = Real::start(quick_ttl()).await;
        let hub = real.world.hub.clone();
        assert_eq!(hub.availability(DOC).await, Availability::Missing);

        // content arrives in the tree, which the hive catches up
        let waiting = tokio::task::spawn_local({
            let hub = hub.clone();
            async move { hub.ready(DOC).await }
        });
        let held = hub.open(DOC).await.unwrap();
        let handle = held.document().open().await;
        held.document().write(handle, put("a", "1")).await.unwrap();
        waiting.await.unwrap().expect("the Hub is not draining");
        assert_eq!(hub.availability(DOC).await, Availability::Ready);

        held.document().close(handle);
        drop(held);
        drop(hub);
        real.finish().await;
    });
}
