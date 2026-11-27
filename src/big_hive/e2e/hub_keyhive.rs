//! The Hub driver on the real keyhive driver: the Hub, its Documents and the Write coordinator run
//! over the keyhive driver's [`Handle`] as their [`Cipher`], and keyhive membership that arrives
//! through [`Handle::ingest`] is what moves a document's key epoch. What [`hub_driver`](super::hub_driver)
//! fakes of keyhive (the cipher) is real here; only readability is still the test's
//! ([`TestCatalog`](super::hub_driver::TestCatalog) says everything is readable).

use std::sync::atomic::AtomicUsize;

use keyhive_core::event::static_event::StaticEvent;

use super::hub_driver::HubWorld;
use super::*;
use crate::cipher::Cipher;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Prepared;
use crate::cipher::Refused;
use crate::cipher::Sealed;
use crate::hub::driver::Config;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::Notice;
use crate::keyhive_driver::tests::documents::remote_commit;
use crate::keyhive_driver::tests::keys::joined;
use crate::keyhive_driver::tests::world::DOC;
use crate::keyhive_driver::tests::world::World as KeyhiveWorld;
use crate::keyhive_driver::tests::world::quick;

/// The session the founder's events arrive from.
const SOURCE: u64 = 7;

/// The keyhive driver's handle, counting the decryptions that found no key: each is a document
/// parking.
struct Spy {
    keyhive: Handle,
    no_key: AtomicUsize,
}

impl Cipher for Spy {
    async fn prepare_encrypt(&self, doc: DocId, plain: Plain) -> Result<Prepared, Refused> {
        self.keyhive.prepare_encrypt(doc, plain).await
    }

    fn settle(&self, token: u64, applied: bool) {
        self.keyhive.settle(token, applied);
    }

    async fn decrypt(&self, doc: DocId, sealed: Vec<Sealed>) -> Result<Vec<Opened>, Refused> {
        let opened = self.keyhive.decrypt(doc, sealed).await?;
        let missing = opened
            .iter()
            .filter(|opened| matches!(opened, Opened::NoKey))
            .count();
        self.no_key.fetch_add(missing, Ordering::SeqCst);
        Ok(opened)
    }
}

#[test]
fn keyhive_events_that_deliver_a_parked_documents_key_requeue_it_and_it_catches_up_to_the_tree() {
    local(async {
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
        let known: BTreeSet<_> = scene
            .founder
            .events_for_agent(us)
            .await
            .unwrap()
            .into_keys()
            .collect();

        let rig = Arc::new(Rig::on(keyhive.db.clone()).await);
        let spy = Arc::new(Spy {
            keyhive: handle.clone(),
            no_key: AtomicUsize::new(0),
        });
        let world: HubWorld<Spy> = HubWorld::with(
            keyhive.db.clone(),
            rig,
            Config::default(),
            Arc::clone(&spy),
            TestDirectory {
                keyhive: Some(scene.doc),
            },
        )
        .await;
        // The composition's one forwarding task: what the keyhive driver tells the hub goes to the
        // Hub driver. No session is open, so nothing is notified.
        let (stop_pump, stopped) = tokio::sync::oneshot::channel::<()>();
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
        let doc = DOC as u8;
        world.enroll(doc).await;

        // The founder writes, which leaves keyhive events we have not been sent, and its commit
        // reaches our tree. The Hub starts the document (it is readable and behind), whose
        // decryption finds no key: it parks.
        let rev = remote_commit(&world.backend, DOC, &scene, &made_change("remote", "1")).await;
        world
            .until(async || spy.no_key.load(Ordering::SeqCst) > 0)
            .await;
        assert_eq!(
            world.frontier_rev(doc).await,
            None,
            "no key, nothing published"
        );

        // The events arrive through keyhive's locked path, and nothing but keyhive says so.
        let fresh: Vec<StaticEvent<_>> = scene
            .founder
            .events_for_agent(us)
            .await
            .unwrap()
            .into_iter()
            .filter(|(digest, _)| !known.contains(digest))
            .map(|(_, event)| StaticEvent::from(event))
            .collect();
        assert!(!fresh.is_empty(), "the founder's write made events for us");
        handle.ingest(SOURCE, &fresh).await.unwrap();

        world
            .until(async || world.frontier_rev(doc).await == Some(rev))
            .await;
        assert_eq!(world.tree_rev_of(doc).await, rev);

        // shutdown runs the other way round from construction: the pump (which holds a Hub handle
        // and reads the keyhive driver's notices) first, then the Hub, then the keyhive driver
        stop_pump.send(()).unwrap();
        let notices = pump.await.unwrap();
        drop(world.finish_loops().await);
        drop(spy);
        drop(handle);
        assert!(matches!(keyhive_loop.await.unwrap(), Exit::Closed));
        drop(notices);
    });
}
