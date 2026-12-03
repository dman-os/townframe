//! [`FilePersistence`]: the fork's [`Persistence`] over a [`BlobFiles`] and a SQLite database.
//!
//! The store's actor calls [`Persistence::record`] without waiting, so the changes go through one
//! writer task that applies them in order. Before a batch commits it flushes the files that the
//! batch claims (a complete or progressing entry), so a committed row never names bytes that were
//! not durable first; a crash between the flush and the commit leaves files nobody references,
//! which the next [`FilePersistence::open`] sweeps. Rows are only changed in transactions, so the
//! entry table and the tags are never torn.
//!
//! A failure of the writer (a full disk, a failed flush) is kept: every later [`Persistence::sync`]
//! and [`Persistence::create`] answers with it, and the writer applies nothing more, because later
//! changes would claim state the failed one was meant to make durable first.
use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use bao_tree::BaoTree;
use iroh_blobs::BlobFormat;
use iroh_blobs::Hash;
use iroh_blobs::HashAndFormat;
use iroh_blobs::api::Tag;
use iroh_blobs::api::blobs::Bitfield;
use iroh_blobs::store::IROH_BLOCK_SIZE;
use iroh_blobs::store::mem::Backing;
use iroh_blobs::store::mem::Change;
use iroh_blobs::store::mem::PersistFuture;
use iroh_blobs::store::mem::Persistence;
use iroh_blobs::store::mem::Restored;
use iroh_blobs::store::mem::RestoredEntry;
use sqlite_rs::SqlError;
use sqlite_rs::SqliteDb;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::Db;
use crate::files::BlobFiles;
use crate::files::FileKind;
use crate::sqlite::queries;

const KIND_COMPLETE: i64 = 0;
const KIND_PARTIAL: i64 = 1;
const KIND_VIRTUAL: i64 = 2;

enum Msg {
    Change(Change),
    /// Answered once every change before it is applied.
    Barrier(oneshot::Sender<()>),
}

/// State shared by the persistence and its writer.
struct Shared {
    failure: Mutex<Option<(io::ErrorKind, String)>>,
    /// Test hook: the writer drops everything it has not applied yet.
    crashed: AtomicBool,
}

impl Shared {
    fn check(&self) -> io::Result<()> {
        match &*self.failure.lock().expect("failure lock poisoned") {
            None => Ok(()),
            Some((kind, message)) => Err(io::Error::new(*kind, message.clone())),
        }
    }
}

/// See the [module docs](self).
pub struct FilePersistence<F> {
    files: Arc<F>,
    next_id: AtomicU64,
    tx: mpsc::UnboundedSender<Msg>,
    shared: Arc<Shared>,
    restored: Mutex<Option<Restored>>,
}

impl<F> std::fmt::Debug for FilePersistence<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FilePersistence").finish_non_exhaustive()
    }
}

fn sql_error(error: SqlError) -> io::Error {
    io::Error::other(error)
}

fn hash_from(bytes: Vec<u8>) -> Hash {
    let bytes: [u8; 32] = bytes
        .try_into()
        .expect("a hash column holds 32 octets: only this crate writes it");
    Hash::from(bytes)
}

impl<F: BlobFiles> FilePersistence<F> {
    /// Opens the persistence over `files` and `db`: applies the migrations, drops the entries whose
    /// files are gone or short (a browser may evict storage; a crash may lose files) and returns
    /// their hashes, and sweeps the files no entry references.
    ///
    /// Pass the result to `MemStore::open`.
    pub async fn open(files: F, db: Db) -> io::Result<(Arc<Self>, Vec<Hash>)> {
        db.apply_migrations(queries::MIGRATION_TABLE, queries::MIGRATIONS)
            .await
            .map_err(sql_error)?;
        let files = Arc::new(files);
        // One snapshot: the entries and the tags are read as of the same moment.
        let snapshot = db.begin_read().await.map_err(sql_error)?;
        let rows = queries::all_entries(&snapshot).await.map_err(sql_error)?;
        let tags = queries::all_tags(&snapshot).await.map_err(sql_error)?;
        Db::end_read(snapshot).await.map_err(sql_error)?;
        let present: HashSet<(u64, FileKind)> = files.list().await?.into_iter().collect();

        let mut entries = Vec::with_capacity(rows.len());
        let mut dropped = Vec::new();
        let mut referenced = HashSet::new();
        let mut max_id = present.iter().map(|(id, _)| *id).max().unwrap_or(0);
        for row in rows {
            let hash = hash_from(row.hash);
            let size = row.size as u64;
            let entry = match (row.kind, row.file_id) {
                (KIND_VIRTUAL, _) => Some(RestoredEntry::Virtual {
                    hash,
                    outboard: row.outboard.unwrap_or_default().into(),
                    size,
                    provider: row.provider.unwrap_or_default(),
                }),
                (kind, Some(id)) => {
                    let id = id as u64;
                    max_id = max_id.max(id);
                    let both = present.contains(&(id, FileKind::Data))
                        && present.contains(&(id, FileKind::Outboard));
                    if !both {
                        None
                    } else {
                        let backing = Backing {
                            id,
                            data: files.open(id, FileKind::Data).await?,
                            outboard: files.open(id, FileKind::Outboard).await?,
                        };
                        if kind == KIND_COMPLETE {
                            let outboard_size = BaoTree::new(size, IROH_BLOCK_SIZE).outboard_size();
                            if backing.data.size()? != size
                                || backing.outboard.size()? != outboard_size
                            {
                                None
                            } else {
                                Some(RestoredEntry::Complete {
                                    hash,
                                    size,
                                    backing,
                                })
                            }
                        } else {
                            let bitfield: Bitfield = postcard::from_bytes(
                                &row.bitfield.expect("a partial row has its ranges"),
                            )
                            .expect("only this crate writes the ranges");
                            Some(RestoredEntry::Partial {
                                hash,
                                bitfield,
                                backing,
                            })
                        }
                    }
                }
                (kind, None) => panic!("a stored entry of kind {kind} has no files"),
            };
            match entry {
                Some(entry) => {
                    if let RestoredEntry::Complete { backing, .. }
                    | RestoredEntry::Partial { backing, .. } = &entry
                    {
                        referenced.insert(backing.id);
                    }
                    entries.push(entry)
                }
                None => dropped.push(hash),
            }
        }
        let tags = tags
            .into_iter()
            .map(|row| {
                let format = match row.format {
                    0 => BlobFormat::Raw,
                    _ => BlobFormat::HashSeq,
                };
                (
                    Tag::from(row.name.as_slice()),
                    HashAndFormat {
                        hash: hash_from(row.hash),
                        format,
                    },
                )
            })
            .collect();

        if !dropped.is_empty() {
            tracing::warn!(
                count = dropped.len(),
                "dropping entries whose files are gone"
            );
            let drop_rows = dropped.clone();
            db.write(|tx| {
                Box::pin(async move {
                    for hash in drop_rows {
                        queries::delete_entry(tx, hash.as_bytes().to_vec()).await?;
                    }
                    Ok::<_, SqlError>(())
                })
            })
            .await
            .map_err(sql_error)?;
        }
        // Files nobody references: left by a crash between a flush and its commit, an entry that
        // was dropped above, or a removal that did not finish.
        for (id, kind) in &present {
            if !referenced.contains(id) {
                files.remove(*id, *kind).await?;
            }
        }

        let (tx, rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            failure: Mutex::new(None),
            crashed: AtomicBool::new(false),
        });
        n0_future::task::spawn(writer(rx, Arc::clone(&files), db, Arc::clone(&shared)));
        let this = Arc::new(Self {
            files,
            next_id: AtomicU64::new(max_id + 1),
            tx,
            shared,
            restored: Mutex::new(Some(Restored { entries, tags })),
        });
        Ok((this, dropped))
    }

    /// Test hook: the process dies now. Whatever the writer has not applied is lost and nothing
    /// more is applied; pair it with `CrashFiles::crash` for the files.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn crash(&self) {
        self.shared.crashed.store(true, Ordering::SeqCst);
        let (done, wait) = oneshot::channel();
        self.tx
            .send(Msg::Barrier(done))
            .expect("the writer lives as long as the persistence");
        wait.await.expect("the writer answers the barrier");
    }
}

impl<F: BlobFiles> Persistence for FilePersistence<F> {
    fn restore(&self) -> PersistFuture<'_, io::Result<Restored>> {
        Box::pin(async move {
            Ok(self
                .restored
                .lock()
                .expect("restored lock poisoned")
                .take()
                .expect("a persistence is restored once"))
        })
    }

    fn create(&self) -> PersistFuture<'_, io::Result<Backing>> {
        Box::pin(async move {
            self.shared.check()?;
            let id = self.next_id.fetch_add(1, Ordering::SeqCst);
            Ok(Backing {
                id,
                data: self.files.open(id, FileKind::Data).await?,
                outboard: self.files.open(id, FileKind::Outboard).await?,
            })
        })
    }

    fn record(&self, change: Change) {
        self.tx
            .send(Msg::Change(change))
            .expect("the writer lives as long as the persistence");
    }

    fn sync(&self) -> PersistFuture<'_, io::Result<()>> {
        Box::pin(async move {
            let (done, wait) = oneshot::channel();
            self.tx
                .send(Msg::Barrier(done))
                .expect("the writer lives as long as the persistence");
            wait.await.expect("the writer answers the barrier");
            self.shared.check()
        })
    }
}

async fn writer<F: BlobFiles>(
    mut rx: mpsc::UnboundedReceiver<Msg>,
    files: Arc<F>,
    db: Db,
    shared: Arc<Shared>,
) {
    while let Some(first) = rx.recv().await {
        let mut batch = vec![first];
        while let Ok(more) = rx.try_recv() {
            batch.push(more);
        }
        let mut changes = Vec::new();
        let mut barriers = Vec::new();
        for msg in batch {
            match msg {
                Msg::Change(change) => changes.push(change),
                Msg::Barrier(done) => barriers.push(done),
            }
        }
        let dead = shared.crashed.load(Ordering::SeqCst);
        let failed = shared.check().is_err();
        if !dead
            && !failed
            && let Err(error) = apply(files.as_ref(), &db, changes).await
        {
            tracing::error!(%error, "the blob store could not make a change durable");
            *shared.failure.lock().expect("failure lock poisoned") =
                Some((error.kind(), error.to_string()));
        }
        for done in barriers {
            // A caller that stopped waiting for its barrier cancelled its sync; nothing is lost.
            if done.send(()).is_err() {
                tracing::debug!("a sync was cancelled before the writer reached it");
            }
        }
    }
}

/// Makes `changes` durable: flush what they claim, commit, then remove the files they free.
async fn apply<F: BlobFiles>(files: &F, db: &Db, changes: Vec<Change>) -> io::Result<()> {
    // Of several reports of one entry's progress only the last matters.
    let mut seen = HashSet::new();
    let mut kept = Vec::with_capacity(changes.len());
    for change in changes.into_iter().rev() {
        if let Change::Progress { hash, .. } = &change
            && !seen.insert(*hash)
        {
            continue;
        }
        kept.push(change);
    }
    kept.reverse();

    let mut flushed = HashSet::new();
    for change in &kept {
        if let Change::Progress { backing, .. } | Change::Complete { backing, .. } = change
            && flushed.insert(backing.id)
        {
            backing.data.flush()?;
            backing.outboard.flush()?;
        }
    }

    let freed = db
        .write(|tx| {
            Box::pin(async move {
                let mut freed: Vec<u64> = Vec::new();
                for change in kept {
                    apply_change(tx, change, &mut freed).await?;
                }
                Ok::<_, SqlError>(freed)
            })
        })
        .await
        .map_err(sql_error)?;
    for id in freed {
        files.remove(id, FileKind::Data).await?;
        files.remove(id, FileKind::Outboard).await?;
    }
    Ok(())
}

async fn apply_change(
    tx: &mut <Db as SqliteDb>::Write,
    change: Change,
    freed: &mut Vec<u64>,
) -> Result<(), SqlError> {
    // The file an entry's row named before this change is garbage unless the change names it again.
    async fn upsert(
        tx: &mut <Db as SqliteDb>::Write,
        freed: &mut Vec<u64>,
        hash: Hash,
        row: Row,
    ) -> Result<(), SqlError> {
        let key = hash.as_bytes().to_vec();
        if let Some(Some(old)) = queries::entry_file_id(&*tx, key.clone()).await?
            && Some(old) != row.file_id
        {
            freed.push(old as u64);
        }
        queries::upsert_entry(
            tx,
            key,
            row.kind,
            row.size as i64,
            row.file_id,
            row.bitfield,
            row.outboard,
            row.provider,
        )
        .await?;
        Ok(())
    }
    struct Row {
        kind: i64,
        size: u64,
        file_id: Option<i64>,
        bitfield: Option<Vec<u8>>,
        outboard: Option<Vec<u8>>,
        provider: Option<String>,
    }

    match change {
        Change::Progress {
            hash,
            backing,
            bitfield,
        } => {
            let row = Row {
                kind: KIND_PARTIAL,
                size: bitfield.size(),
                file_id: Some(backing.id as i64),
                bitfield: Some(postcard::to_allocvec(&bitfield).expect("ranges encode")),
                outboard: None,
                provider: None,
            };
            upsert(tx, freed, hash, row).await
        }
        Change::Complete {
            hash,
            backing,
            size,
        } => {
            let row = Row {
                kind: KIND_COMPLETE,
                size,
                file_id: Some(backing.id as i64),
                bitfield: None,
                outboard: None,
                provider: None,
            };
            upsert(tx, freed, hash, row).await
        }
        Change::Virtual {
            hash,
            outboard,
            size,
            provider,
        } => {
            let row = Row {
                kind: KIND_VIRTUAL,
                size,
                file_id: None,
                bitfield: None,
                outboard: Some(outboard.to_vec()),
                provider: Some(provider),
            };
            upsert(tx, freed, hash, row).await
        }
        Change::Delete(hashes) => {
            for hash in hashes {
                let key = hash.as_bytes().to_vec();
                if let Some(Some(old)) = queries::entry_file_id(&*tx, key.clone()).await? {
                    freed.push(old as u64);
                }
                queries::delete_entry(tx, key).await?;
            }
            Ok(())
        }
        Change::Discard(backing) => {
            freed.push(backing.id);
            Ok(())
        }
        Change::SetTag(tag, value) => {
            let format = match value.format {
                BlobFormat::Raw => 0,
                BlobFormat::HashSeq => 1,
            };
            queries::upsert_tag(
                tx,
                tag.as_ref().to_vec(),
                value.hash.as_bytes().to_vec(),
                format,
            )
            .await?;
            Ok(())
        }
        Change::RemoveTag(tag) => {
            queries::delete_tag(tx, tag.as_ref().to_vec()).await?;
            Ok(())
        }
    }
}
