//! The Hub driver on the real keyhive driver: the Hub, its Documents and the Write coordinator run
//! over the keyhive driver's [`Handle`] as their [`Cipher`], and keyhive membership that arrives
//! through [`Handle::ingest`] is what moves a document's key epoch. What [`hub_driver`](super::hub_driver)
//! fakes of keyhive (the cipher) is real here, and so is readability
//! ([`KeylineCatalog`], which also names each document to the keyhive driver).

use std::sync::atomic::AtomicUsize;

use keyhive_core::event::static_event::StaticEvent;

use keyline::power::Power;
use keyline_sqlite::SqliteKeyline;

use super::hub_driver::HubWorld;
use super::*;
use crate::cipher::Cipher;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Prepared;
use crate::cipher::Refused;
use crate::cipher::Sealed;
use crate::hub::catalog::KeylineCatalog;
use crate::hub::driver::Config;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::Notice;
use crate::keyhive_driver::tests::documents::commit_remote;
use crate::keyhive_driver::tests::documents::remote_commit;
use crate::keyhive_driver::tests::documents::remote_write;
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

/// What the Hub asks readability of: the production catalog, over the hive's Keyline.
type Catalog = KeylineCatalog<TestDirectory, Database>;

/// The Hub driver over the real keyhive driver, with the one forwarding task the composition
/// owns: what the keyhive driver tells the Hub goes to the Hub driver. No session is open, so
/// nothing is notified.
struct Stack {
    keyhive: KeyhiveWorld<Database>,
    handle: Handle,
    spy: Arc<Spy>,
    world: HubWorld<Spy, Catalog>,
    stop_pump: tokio::sync::oneshot::Sender<()>,
    pump: tokio::task::JoinHandle<async_channel::Receiver<Notice>>,
    keyhive_loop: tokio::task::JoinHandle<Exit>,
}

impl Stack {
    /// Test document `n` of each `(n, document)` is that document of the keyhive.
    async fn start(keyhive: KeyhiveWorld<Database>, docs: &[(u8, DocumentId)]) -> Self {
        let (handle, notices, keyhive_loop) = Handle::attach(
            quick(),
            Arc::new(web_time::Instant::now),
            Arc::clone(&keyhive.hive),
        );
        let keyhive_loop = tokio::task::spawn_local(keyhive_loop);
        let rig = Arc::new(Rig::on(keyhive.db.clone()).await);
        let spy = Arc::new(Spy {
            keyhive: handle.clone(),
            no_key: AtomicUsize::new(0),
        });
        let directory = TestDirectory::of(docs.iter().copied());
        let world: HubWorld<Spy, Catalog> = HubWorld::with(
            keyhive.db.clone(),
            rig,
            Config::default(),
            Arc::clone(&spy),
            Arc::new(KeylineCatalog::new(
                directory.clone(),
                SqliteKeyline::new(keyhive.db.clone()),
                handle.clone(),
                keyhive.identifier(),
            )),
            directory,
        )
        .await;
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
        for (doc, _) in docs {
            world.enroll(*doc).await;
        }
        Self {
            keyhive,
            handle,
            spy,
            world,
            stop_pump,
            pump,
            keyhive_loop,
        }
    }

    /// Shutdown runs the other way round from construction: the pump (which holds a Hub handle
    /// and reads the keyhive driver's notices) first, then the Hub, then the keyhive driver.
    async fn finish(self) {
        self.stop_pump.send(()).unwrap();
        let notices = self.pump.await.unwrap();
        drop(self.world.finish_loops().await);
        drop(self.spy);
        drop(self.handle);
        assert!(matches!(self.keyhive_loop.await.unwrap(), Exit::Closed));
        drop(notices);
    }
}

#[test]
fn keyhive_events_that_deliver_a_parked_documents_key_requeue_it_and_it_catches_up_to_the_tree() {
    local(async {
        let keyhive = KeyhiveWorld::on(fresh_db().await).await;
        let scene = keyhive.founded().await;
        let us = keyhive.identifier();
        let stack = Stack::start(keyhive, &[(DOC as u8, scene.doc)]).await;
        let (world, handle, spy) = (&stack.world, &stack.handle, &stack.spy);
        joined(handle, &scene).await;
        let known: BTreeSet<_> = scene
            .founder
            .events_for_agent(us)
            .await
            .unwrap()
            .into_keys()
            .collect();
        let doc = DOC as u8;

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
        stack.finish().await;
    });
}

#[test]
fn a_document_we_may_not_read_is_not_hydrated_until_keyhive_grants_us_it_and_one_granted_before_its_tree_arrives_is()
 {
    local(async {
        let keyhive = KeyhiveWorld::on(fresh_db().await).await;
        // A: the founder makes us a reader and writes; the commit reaches our tree before the
        // events that make us a member reach our keyhive.
        let (a_doc, b_doc) = (1, 2);
        let a = keyhive.unshared().await;
        keyhive.grant(&a, Power::Read).await;
        let a_write = remote_write(a_doc.into(), &a, &made_change("remote", "1")).await;
        // B: keyhive learns of it, and that we are a reader, before its tree exists.
        let b = keyhive.unshared().await;
        keyhive.grant(&b, Power::Read).await;
        let b_write = remote_write(b_doc.into(), &b, &made_change("remote", "1")).await;
        let b_events = keyhive.events_for_us(&b).await;
        let stack = Stack::start(keyhive, &[(a_doc, a.doc), (b_doc, b.doc)]).await;
        let (world, handle) = (&stack.world, &stack.handle);

        // B's membership arrives first, and nothing has named its document.
        handle.ingest(SOURCE, &b_events).await.unwrap();

        // A's commit arrives. The Hub learns of the tree and finds nothing it may read: no
        // Document starts.
        let a_rev = commit_remote(&world.backend, a_write).await;
        world.cursor_at(a_rev).await;
        assert_eq!(
            world.started(),
            0,
            "a document we are not a member of is not hydrated"
        );
        assert_eq!(world.frontier_rev(a_doc).await, None);

        // We are granted A through keyhive's locked path, and the Hub catches it up.
        let a_events = stack.keyhive.events_for_us(&a).await;
        handle.ingest(SOURCE, &a_events).await.unwrap();
        world
            .until(async || world.frontier_rev(a_doc).await == Some(a_rev))
            .await;
        assert_eq!(world.started(), 1);

        // B's commit arrives, for a document keyhive knew before the Hub did and that we may
        // read: it is started and caught up on arrival.
        let b_rev = commit_remote(&world.backend, b_write).await;
        world
            .until(async || world.frontier_rev(b_doc).await == Some(b_rev))
            .await;
        assert_eq!(world.started(), 2);
        stack.finish().await;
    });
}
