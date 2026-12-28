//! The write API of a document handle, driven the way big_cabinet would drive it: through
//! [`HubHandle`] and the [`DocumentHandle`] it hands out, over real SQLite and the real keyhive
//! driver. Nothing here reaches into a machine, a driver's inputs or a stored row; what is not
//! the public surface is the fixture's (see the "fixture" notes on [`Real`]).
//!
//! Covered: keyhive's refusal ([`Rejected::Denied`], [`PlanError::Denied`]) and the availability
//! of a document ([`HubHandle::availability`], [`HubHandle::ready`]). The write at chosen heads, the
//! commit message and the caller's typed failure are tested through the facade, in
//! `hub_keyhive`.

use std::time::Duration;

use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use tokio::sync::oneshot;

use super::hub_driver::HubWorld;
use super::hub_driver::TestCatalog;
use super::hub_driver::entry;
use super::*;
use crate::coordinator::PlanError;
use crate::document::Rejected;
use crate::document::Work;
use crate::hub::Availability;
use crate::hub::driver::Config;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::Notice;
use crate::keyhive_driver::tests::keys::joined;
use crate::keyhive_driver::tests::world::DOC;
use crate::keyhive_driver::tests::world::Mine;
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
    world: HubWorld<Mine>,
    handle: Mine,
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
            crate::keyhive_driver::Config::default().idle,
            crate::Observer::default(),
            Arc::new(web_time::Instant::now),
            Arc::clone(&keyhive.hive),
            Arc::default(),
        );
        let handle = Mine {
            handle,
            us: keyhive.us,
        };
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

        let rig = Arc::new(Rig::on_as(keyhive.db.clone(), keyhive.us).await);
        let world: HubWorld<Mine> = HubWorld::with(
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
                            Notice::Barrier(reply) => reply.send(()).unwrap(),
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

fn quick_ttl() -> Config {
    let mut config = Config::default();
    config.document.machine.idle_ttl = Duration::from_millis(30);
    config
}

#[test]
fn a_write_keyhive_refuses_is_denied_alone_and_in_a_plan_and_leaves_nothing() {
    local(async {
        let mut real = Real::start(quick_ttl()).await;
        let hub = real.world.hub.clone();
        let held = hub.open(DOC).await.unwrap();
        let document = held.document();
        let handle = document.open().await;
        document
            .write(handle, fixture_individual(), put("before", "1"))
            .await
            .unwrap();

        real.founder_revokes_us().await;

        let denied = document
            .write(handle, fixture_individual(), put("k", "v"))
            .await
            .expect_err("keyhive refuses the writer");
        assert_eq!(denied, Rejected::Denied);
        assert!(document.read(handle, get("k")).await.unwrap().is_none());

        let answer = hub
            .submit(vec![entry(DOC, Work::Op(put("p", "v")))])
            .await
            .unwrap();
        assert_eq!(answer, Err(PlanError::Denied { doc: DOC }));
        assert!(document.read(handle, get("p")).await.unwrap().is_none());
        // What we wrote *before* the revocation is withheld too, which is the watermark's
        // fail-closed rule and not a lost write (ADR 070, decision 5): the founder's revocation
        // retains the heads the founder had applied, and the founder never held this document's
        // content, so the revocation names no heads for it. A revoked author's changes on a
        // document the watermark does not name are all withheld, our own included: the Document
        // learns of the revocation, audits what it applied and rebuilds from storage without
        // them. (Old `big_repo` never re-judged applied content, so a live handle kept showing
        // it; it had no author filter on any commit.) The bytes stay stored and relayed.
        while document
            .read(handle, get("before"))
            .await
            .unwrap()
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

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
        assert_eq!(
            hub.availability(crate::hub::Subject::Doc {
                by: [0; 32],
                doc: DOC
            })
            .await,
            Availability::Missing
        );

        // content arrives in the tree, which the hive catches up
        let waiting = tokio::task::spawn_local({
            let hub = hub.clone();
            async move { hub.ready(DOC).await }
        });
        let held = hub.open(DOC).await.unwrap();
        let handle = held.document().open().await;
        held.document()
            .write(handle, fixture_individual(), put("a", "1"))
            .await
            .unwrap();
        waiting.await.unwrap().expect("the Hub is not draining");
        assert_eq!(
            hub.availability(crate::hub::Subject::Doc {
                by: [0; 32],
                doc: DOC
            })
            .await,
            Availability::Ready
        );

        held.document().close(handle);
        drop(held);
        drop(hub);
        real.finish().await;
    });
}
