//! The real keyhive under the driver e2e tests. The default for a test is this one: the keyhive
//! driver over a SQLite database, the node's own identity founding the documents the test
//! names, so encryption, decryption, key epochs and the lock are keyhive's. A test keeps the
//! [`FakeCipher`](super::FakeCipher) only when it needs a fault keyhive cannot produce on demand
//! (a stale epoch at a chosen moment, a forced denial, a key that has not arrived) or content
//! sealed by hand, and says which in a comment on the test.

use std::collections::BTreeMap;
use std::sync::Arc;

use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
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
        founding: bool,
    ) -> (Self, Arc<Rig<Database>>, Arc<Watched<Mine>>, TestDirectory) {
        let db = fresh_db().await;
        let world = if founding {
            KeyhiveWorld::on_founding(db).await
        } else {
            KeyhiveWorld::on(db).await
        };
        let (handle, notices, run) = Handle::attach(
            quick(),
            crate::keyhive_driver::Config::default().idle,
            crate::Observer::default(),
            clock(),
            Arc::clone(&world.hive),
            Arc::default(),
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
        Self::real_on(docs, false).await
    }

    /// [`real`](Self::real) for a test of a plan that founds a document: the keyhive's hive writes a
    /// founding's content through this world's backend, as the facade's does.
    pub(crate) async fn real_founding(docs: &[u8]) -> Self {
        Self::real_on(docs, true).await
    }

    async fn real_on(docs: &[u8], founding: bool) -> Self {
        let (keyhive, rig, cipher, directory) = Keyhive::start(docs, founding).await;
        let mut world = Self::with(keyhive.world.db.clone(), rig, cipher, directory).await;
        if let Some(cell) = &keyhive.world.founder {
            cell.set(
                Arc::clone(&world.backend) as Arc<dyn crate::keyhive_driver::Founder<Database>>
            )
            .ok()
            .expect("a founder is bound once");
        }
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

    /// The keyhive document a test document stands for, as the hive's directory names it.
    pub(crate) fn keyhive_doc(&self, doc: u8) -> DocumentId {
        self.keyhive
            .as_ref()
            .expect("a hive on the real keyhive")
            .documents
            .get(&doc)
            .copied()
            .expect("the test document was founded")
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

/// A [`Cipher`] that remembers what it was asked, whichever cipher answers: the real keyhive
/// driver or the [`FakeCipher`]. Derefs to the cipher it wraps, so a test reaches the fake's
/// controls through it.
pub(crate) struct Watched<C> {
    pub inner: C,
    /// `(document, token)` of every preparation, in order.
    pub prepared: Mutex<Vec<(DocId, u64)>>,
    /// `(token, applied)` of every settlement, in order.
    pub settled: Mutex<Vec<(u64, bool)>>,
    /// How many commits each decryption was asked to open.
    pub opened: Mutex<Vec<(DocId, usize)>>,
    /// Every [`Plain`] a preparation was handed, in order: what the cipher was told to name as
    /// predecessors.
    pub plains: Mutex<Vec<(DocId, Plain)>>,
    /// Work to run once, right after the next encryption of a document has been answered and
    /// before the caller hears of it: the point between a plan's encryption and its locked run
    /// at which keyhive can move the document's epoch (see [`Watched::after_encrypting`]).
    after_encrypting: Mutex<BTreeMap<DocId, futures::future::BoxFuture<'static, ()>>>,
}

impl<C> Watched<C> {
    pub(crate) fn new(inner: C) -> Self {
        Self {
            inner,
            prepared: Mutex::default(),
            settled: Mutex::default(),
            opened: Mutex::default(),
            plains: Mutex::default(),
            after_encrypting: Mutex::default(),
        }
    }

    /// Run `work` once, between the next encryption of `doc` being answered and the caller hearing
    /// of it. A membership change made there moves the document's epoch after its encryption and
    /// before whatever commits it, which keyhive cannot be made to do on demand otherwise.
    pub(crate) fn after_encrypting(
        &self,
        doc: DocId,
        work: impl Future<Output = ()> + Send + 'static,
    ) {
        let planted = self
            .after_encrypting
            .lock()
            .unwrap()
            .insert(doc, Box::pin(work));
        assert!(planted.is_none(), "one hook per document at a time");
    }

    /// Every encryption was settled, exactly once.
    pub(crate) fn assert_settled(&self) {
        let prepared: BTreeSet<_> = self
            .prepared
            .lock()
            .unwrap()
            .iter()
            .map(|(_, token)| *token)
            .collect();
        let settled: Vec<_> = self
            .settled
            .lock()
            .unwrap()
            .iter()
            .map(|(token, _)| *token)
            .collect();
        assert_eq!(
            settled.iter().copied().collect::<BTreeSet<_>>(),
            prepared,
            "every encryption is settled"
        );
        assert_eq!(
            settled.len(),
            prepared.len(),
            "and exactly once: {settled:?}"
        );
    }

    pub(crate) fn encryptions_of(&self, doc: DocId) -> usize {
        self.prepared
            .lock()
            .unwrap()
            .iter()
            .filter(|(d, _)| *d == doc)
            .count()
    }
}

impl<C> std::ops::Deref for Watched<C> {
    type Target = C;

    fn deref(&self) -> &C {
        &self.inner
    }
}

impl<C: Cipher + Sync> Cipher for Watched<C> {
    async fn prepare_encrypt(
        &self,
        doc: DocId,
        by: IndividualId,
        plains: Vec<Plain>,
    ) -> Result<Prepared, Refused> {
        let asked = plains.clone();
        let prepared = self.inner.prepare_encrypt(doc, by, plains).await?;
        self.prepared.lock().unwrap().push((doc, prepared.token));
        self.plains
            .lock()
            .unwrap()
            .extend(asked.into_iter().map(|plain| (doc, plain)));
        let hook = self.after_encrypting.lock().unwrap().remove(&doc);
        if let Some(hook) = hook {
            hook.await;
        }
        Ok(prepared)
    }

    fn settle(&self, token: u64, applied: bool) {
        self.inner.settle(token, applied);
        self.settled.lock().unwrap().push((token, applied));
    }

    async fn commit_plan(
        &self,
        op: &crate::cipher::PlanOp,
        entries: crate::cipher::PlanEntries,
        rows: Option<crate::executor::Rows>,
    ) -> Result<crate::executor::Executed, crate::keyhive_driver::PlanStop> {
        self.inner.commit_plan(op, entries, rows).await
    }

    async fn decrypt(&self, doc: DocId, sealed: Vec<Sealed>) -> Result<Vec<Opened>, Refused> {
        self.opened.lock().unwrap().push((doc, sealed.len()));
        self.inner.decrypt(doc, sealed).await
    }

    async fn checkpoint(
        &self,
        doc: DocId,
        heads: Vec<(sedimentree_core::loose_commit::id::CommitId, Vec<u8>)>,
    ) -> Result<Option<(IndividualId, Plain)>, Refused> {
        self.inner.checkpoint(doc, heads).await
    }
}

/// A change another node made on a document of its own, encrypted by `cipher` and committed to
/// this hive's tree for `doc` through `backend` the way a remote commit arrives (it moves the
/// change feed). Answers the tree's revision after it.
pub(crate) async fn commit_remote<C: Cipher>(
    backend: &Faulty,
    cipher: &C,
    doc: DocId,
    change: &automerge::Change,
) -> Rev {
    let Outcome::Done((encrypted, extras)) = translate::encrypt(
        cipher,
        doc,
        fixture_individual(),
        vec![Draft {
            bytes: change.raw_bytes().to_vec(),
            fragment: None,
        }],
    )
    .await
    else {
        panic!("the cipher encrypts");
    };
    let verdict = backend
        .commit(
            vec![Write {
                doc,
                changes: Some((encrypted.clone(), extras)),
                frontier: None,
                if_epoch: Some(encrypted.epoch),
                // a stored change is not an applied one: this fixture moves the tree only
                applied: None,
            }],
            None,
        )
        .await
        .expect("the backend runs it");
    cipher.settle(encrypted.token, true);
    committed(verdict)
        .tree_rev
        .expect("a new commit moved the tree")
}
