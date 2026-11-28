//! The real keyhive under the driver e2e tests. The default for a test is this one: the keyhive
//! driver over a SQLite database, the node's own identity founding the documents the test
//! names, so encryption, decryption, key epochs and the lock are keyhive's. A test keeps the
//! [`FakeCipher`](super::FakeCipher) only when it needs a fault keyhive cannot produce on demand
//! (a stale epoch at a chosen moment, a forced denial, a key that has not arrived) or content
//! sealed by hand, and says which in a comment on the test.

use std::collections::BTreeMap;
use std::sync::Arc;

use keyhive_core::principal::document::id::DocumentId;
use sqlite_rs::Database;
use tokio::task::JoinHandle;

use super::*;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Founded;
use crate::keyhive_driver::Founding;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::Notice;
use crate::keyhive_driver::tests::world::Mine;
use crate::keyhive_driver::tests::world::World as KeyhiveWorld;
use crate::keyhive_driver::tests::world::quick;

/// The keyhive driver's loop, and what the hive around it must keep alive until the end: the
/// notices it sends (nobody drains them unless the test wires a Hub to them).
pub(crate) struct Keyhive {
    pub world: KeyhiveWorld<Database>,
    pub documents: BTreeMap<u8, DocumentId>,
    pub notices: Option<async_channel::Receiver<Notice>>,
    run: JoinHandle<Exit>,
}

impl Keyhive {
    /// A keyhive over a fresh database, acting as the node's identity, that has founded the test
    /// documents `docs` (named by their byte, as the hub names them), and the rig, cipher and
    /// directory to build a hive on it with. The cipher is the driver's own, which also notes
    /// what it was asked ([`Watched`]).
    pub(crate) async fn start(
        docs: &[u8],
    ) -> (Self, Arc<Rig<Database>>, Arc<Watched<Mine>>, TestDirectory) {
        let world = KeyhiveWorld::on(fresh_db().await).await;
        let (handle, notices, run) = Handle::attach(
            quick(),
            crate::keyhive_driver::Config::default().idle,
            clock(),
            Arc::clone(&world.hive),
        );
        let mine = Mine {
            handle,
            us: world.us,
        };
        let run = tokio::task::spawn_local(run);
        let mut documents = BTreeMap::new();
        for doc in docs {
            match mine
                .found_document(DocId::from(*doc), None, &Founding::default())
                .await
                .expect("the founding commits")
            {
                Founded::Document { id, created: true } => {
                    documents.insert(*doc, id);
                }
                other => panic!("a fresh founding makes a document: {other:?}"),
            }
        }
        let rig = Arc::new(Rig::on_as(world.db.clone(), world.us).await);
        let directory = TestDirectory::of(documents.clone());
        (
            Self {
                world,
                documents,
                notices: Some(notices),
                run,
            },
            rig,
            Arc::new(Watched::new(mine)),
            directory,
        )
    }

    /// The keyhive driver ends once every handle on it is dropped, which the hive around it did
    /// before this: wait for it to say it was closed, not crashed.
    pub(crate) async fn finish(self) {
        assert!(matches!(
            self.run.await.expect("the keyhive loop ended cleanly"),
            Exit::Closed
        ));
        drop(self.notices);
    }
}

impl World<Watched<Mine>> {
    /// A hive on the real keyhive whose node has founded documents `docs`.
    pub(crate) async fn real(docs: &[u8]) -> Self {
        let (keyhive, rig, cipher, directory) = Keyhive::start(docs).await;
        let mut world = Self::with(keyhive.world.db.clone(), rig, cipher, directory).await;
        world.keyhive = Some(keyhive);
        world
    }

    /// The directory the hive was built with: the test documents are the keyhive's founded ones.
    pub(crate) fn directory(&self) -> TestDirectory {
        TestDirectory::of(
            self.keyhive
                .as_ref()
                .expect("a hive on the real keyhive")
                .documents
                .clone(),
        )
    }

    /// [`World::finish`] for a hive on the real keyhive: the same checks, and then the keyhive's
    /// own loop is wound down last (shutdown runs the other way round from construction).
    pub(crate) async fn finish(mut self) {
        let keyhive = self.keyhive.take().expect("a hive on the real keyhive");
        let cipher = self.finish_loops().await;
        cipher.assert_settled();
        drop(cipher);
        keyhive.finish().await;
    }
}
