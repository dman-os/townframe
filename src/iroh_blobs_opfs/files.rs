//! Where the bytes of the entries live: a [`BlobFiles`] hands out [`SyncFile`]s by `(id, kind)`.
//!
//! - [`MemFiles`]: in memory, shared by clones, so a clone is "the same disk" after a restart.
//! - [`DirFiles`] (unix): a directory of `<id>.data` / `<id>.obao` files, the native backend and
//!   the temp-dir backend of the tests.
//! - The browser backend (OPFS sync access handles) implements the same trait.
//!
//! [`CrashFiles`] wraps any of them and models what a crash does to writes that were never
//! flushed.
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;

use iroh_blobs::store::mem::MemFile;
use iroh_blobs::store::mem::PersistFuture;
use iroh_blobs::store::mem::SyncFile;

/// Which of the two files of an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FileKind {
    /// The data of the entry.
    Data,
    /// The outboard of the entry.
    Outboard,
}

impl FileKind {
    /// The name of the file `id` of this kind: `<id>.data` or `<id>.obao`.
    pub(crate) fn file_name(self, id: u64) -> String {
        let extension = match self {
            FileKind::Data => "data",
            FileKind::Outboard => "obao",
        };
        format!("{id}.{extension}")
    }

    /// The inverse of [`Self::file_name`]; `None` for a name this crate did not make.
    pub(crate) fn parse(name: &str) -> Option<(u64, FileKind)> {
        let (id, extension) = name.split_once('.')?;
        let kind = match extension {
            "data" => FileKind::Data,
            "obao" => FileKind::Outboard,
            _ => return None,
        };
        Some((id.parse().ok()?, kind))
    }
}

/// A namespace of files, named by `(id, kind)`.
///
/// Opening is async because not every platform can open synchronously (browser OPFS); the files
/// it returns are synchronous. An implementation keeps at most one open [`SyncFile`] per name
/// alive at a time if the platform needs exclusive handles, and releases the platform handle when
/// the last `Arc` of it drops. Removing a file whose handle is still held is deferred until it is
/// released.
pub trait BlobFiles: Send + Sync + 'static {
    /// Opens the file, creating it empty if it does not exist.
    fn open(&self, id: u64, kind: FileKind) -> PersistFuture<'_, io::Result<Arc<dyn SyncFile>>>;
    /// Removes the file. A file that does not exist is not an error.
    fn remove(&self, id: u64, kind: FileKind) -> PersistFuture<'_, io::Result<()>>;
    /// Every file there is.
    fn list(&self) -> PersistFuture<'_, io::Result<Vec<(u64, FileKind)>>>;
}

/// Files by name, shared.
type Registry<T> = Arc<Mutex<BTreeMap<(u64, FileKind), Arc<T>>>>;

/// Files in memory. Clones share the files.
#[derive(Debug, Clone, Default)]
pub struct MemFiles(Registry<MemFile>);

impl BlobFiles for MemFiles {
    fn open(&self, id: u64, kind: FileKind) -> PersistFuture<'_, io::Result<Arc<dyn SyncFile>>> {
        Box::pin(async move {
            let mut files = self.0.lock().expect("mem files lock poisoned");
            let file: Arc<dyn SyncFile> =
                Arc::<MemFile>::clone(files.entry((id, kind)).or_default());
            Ok(file)
        })
    }

    fn remove(&self, id: u64, kind: FileKind) -> PersistFuture<'_, io::Result<()>> {
        Box::pin(async move {
            self.0
                .lock()
                .expect("mem files lock poisoned")
                .remove(&(id, kind));
            Ok(())
        })
    }

    fn list(&self) -> PersistFuture<'_, io::Result<Vec<(u64, FileKind)>>> {
        Box::pin(async move {
            Ok(self
                .0
                .lock()
                .expect("mem files lock poisoned")
                .keys()
                .copied()
                .collect())
        })
    }
}

#[cfg(unix)]
pub use dir::DirFiles;

#[cfg(unix)]
mod dir {
    use std::fs::File;
    use std::fs::OpenOptions;
    use std::io;
    use std::os::unix::fs::FileExt;
    use std::path::PathBuf;
    use std::sync::Arc;

    use iroh_blobs::store::mem::PersistFuture;
    use iroh_blobs::store::mem::SyncFile;

    use super::BlobFiles;
    use super::FileKind;

    /// Files in a directory: `<id>.data` and `<id>.obao`.
    #[derive(Debug, Clone)]
    pub struct DirFiles(PathBuf);

    impl DirFiles {
        /// Uses `dir`, which must exist.
        pub fn new(dir: impl Into<PathBuf>) -> Self {
            Self(dir.into())
        }

        fn path(&self, id: u64, kind: FileKind) -> PathBuf {
            self.0.join(kind.file_name(id))
        }
    }

    #[derive(Debug)]
    struct StdFile(File);

    impl SyncFile for StdFile {
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            self.0.read_at(buf, offset)
        }

        fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
            self.0.write_all_at(buf, offset)
        }

        fn size(&self) -> io::Result<u64> {
            Ok(self.0.metadata()?.len())
        }

        fn flush(&self) -> io::Result<()> {
            self.0.sync_data()
        }
    }

    impl BlobFiles for DirFiles {
        fn open(
            &self,
            id: u64,
            kind: FileKind,
        ) -> PersistFuture<'_, io::Result<Arc<dyn SyncFile>>> {
            Box::pin(async move {
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(self.path(id, kind))?;
                let file: Arc<dyn SyncFile> = Arc::new(StdFile(file));
                Ok(file)
            })
        }

        fn remove(&self, id: u64, kind: FileKind) -> PersistFuture<'_, io::Result<()>> {
            Box::pin(async move {
                match std::fs::remove_file(self.path(id, kind)) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
                    other => other,
                }
            })
        }

        fn list(&self) -> PersistFuture<'_, io::Result<Vec<(u64, FileKind)>>> {
            Box::pin(async move {
                let mut found = Vec::new();
                for entry in std::fs::read_dir(&self.0)? {
                    let name = entry?.file_name();
                    if let Some(file) = FileKind::parse(&name.to_string_lossy()) {
                        found.push(file);
                    }
                }
                Ok(found)
            })
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub use crash::CrashFiles;

#[cfg(any(test, feature = "test-support"))]
mod crash {
    use std::io;
    use std::sync::Arc;
    use std::sync::Mutex;

    use iroh_blobs::store::mem::PersistFuture;
    use iroh_blobs::store::mem::SyncFile;

    use super::BlobFiles;
    use super::FileKind;

    /// A write that has not been flushed.
    #[derive(Debug, Clone)]
    pub struct PendingWrite {
        /// Which file.
        pub file: (u64, FileKind),
        /// Where in the file.
        pub offset: u64,
        /// What was written.
        pub data: Vec<u8>,
    }

    #[derive(Debug)]
    struct CrashFile {
        name: (u64, FileKind),
        inner: Arc<dyn SyncFile>,
        pending: Mutex<Vec<(u64, Vec<u8>)>>,
    }

    impl CrashFile {
        fn logical_len(&self, pending: &[(u64, Vec<u8>)]) -> io::Result<u64> {
            let mut len = self.inner.size()?;
            for (offset, data) in pending {
                len = len.max(offset + data.len() as u64);
            }
            Ok(len)
        }
    }

    impl SyncFile for CrashFile {
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            let pending = self.pending.lock().expect("crash file lock poisoned");
            let len = self.logical_len(&pending)?;
            if offset >= len {
                return Ok(0);
            }
            let n = buf.len().min((len - offset) as usize);
            let buf = &mut buf[..n];
            // what is durable (zeros where the file is shorter), then every unflushed write over it
            buf.fill(0);
            let mut read = 0;
            while read < n {
                let got = self.inner.read_at(offset + read as u64, &mut buf[read..])?;
                if got == 0 {
                    break;
                }
                read += got;
            }
            for (at, data) in pending.iter() {
                let start = (*at).max(offset);
                let end = (at + data.len() as u64).min(offset + n as u64);
                if start < end {
                    buf[(start - offset) as usize..(end - offset) as usize]
                        .copy_from_slice(&data[(start - at) as usize..(end - at) as usize]);
                }
            }
            Ok(n)
        }

        fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
            self.pending
                .lock()
                .expect("crash file lock poisoned")
                .push((offset, buf.to_vec()));
            Ok(())
        }

        fn size(&self) -> io::Result<u64> {
            let pending = self.pending.lock().expect("crash file lock poisoned");
            self.logical_len(&pending)
        }

        fn flush(&self) -> io::Result<()> {
            let mut pending = self.pending.lock().expect("crash file lock poisoned");
            for (offset, data) in pending.drain(..) {
                self.inner.write_at(offset, &data)?;
            }
            self.inner.flush()
        }
    }

    /// Files that lose their unflushed writes when [`crash`](Self::crash)ed: a write is only
    /// durable once its file is flushed, and a read sees every write, flushed or not, like a page
    /// cache does. Wraps the files of any other backend, which is what stays after a crash.
    #[derive(Debug, Clone)]
    pub struct CrashFiles<F> {
        inner: Arc<F>,
        open: super::Registry<CrashFile>,
    }

    impl<F: BlobFiles> CrashFiles<F> {
        /// Wraps `inner`.
        pub fn new(inner: F) -> Self {
            Self {
                inner: Arc::new(inner),
                open: Default::default(),
            }
        }

        /// The writes that were never flushed, oldest first.
        pub fn pending(&self) -> Vec<PendingWrite> {
            let open = self.open.lock().expect("crash files lock poisoned");
            open.values()
                .flat_map(|file| {
                    let pending = file.pending.lock().expect("crash file lock poisoned");
                    pending
                        .iter()
                        .map(|(offset, data)| PendingWrite {
                            file: file.name,
                            offset: *offset,
                            data: data.clone(),
                        })
                        .collect::<Vec<_>>()
                })
                .collect()
        }

        /// The crash: every unflushed write is lost, except those `survives` says landed anyway
        /// (a disk may persist some of what was never flushed, in any subset).
        pub fn crash(&self, mut survives: impl FnMut(&PendingWrite) -> bool) -> io::Result<()> {
            let open = self.open.lock().expect("crash files lock poisoned");
            for file in open.values() {
                let mut pending = file.pending.lock().expect("crash file lock poisoned");
                for (offset, data) in pending.drain(..) {
                    let write = PendingWrite {
                        file: file.name,
                        offset,
                        data,
                    };
                    if survives(&write) {
                        file.inner.write_at(write.offset, &write.data)?;
                    }
                }
            }
            Ok(())
        }
    }

    impl<F: BlobFiles> BlobFiles for CrashFiles<F> {
        fn open(
            &self,
            id: u64,
            kind: FileKind,
        ) -> PersistFuture<'_, io::Result<Arc<dyn SyncFile>>> {
            Box::pin(async move {
                if let Some(file) = self
                    .open
                    .lock()
                    .expect("crash files lock poisoned")
                    .get(&(id, kind))
                {
                    let file: Arc<dyn SyncFile> = Arc::<CrashFile>::clone(file);
                    return Ok(file);
                }
                let inner = self.inner.open(id, kind).await?;
                let file = Arc::new(CrashFile {
                    name: (id, kind),
                    inner,
                    pending: Default::default(),
                });
                self.open
                    .lock()
                    .expect("crash files lock poisoned")
                    .insert((id, kind), Arc::clone(&file));
                let file: Arc<dyn SyncFile> = file;
                Ok(file)
            })
        }

        fn remove(&self, id: u64, kind: FileKind) -> PersistFuture<'_, io::Result<()>> {
            Box::pin(async move {
                self.open
                    .lock()
                    .expect("crash files lock poisoned")
                    .remove(&(id, kind));
                self.inner.remove(id, kind).await
            })
        }

        fn list(&self) -> PersistFuture<'_, io::Result<Vec<(u64, FileKind)>>> {
            self.inner.list()
        }
    }
}
