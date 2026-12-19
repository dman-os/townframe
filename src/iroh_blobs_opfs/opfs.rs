//! [`OpfsFiles`]: the browser's [`BlobFiles`], on the origin private file system.
//!
//! A file is read and written through a `FileSystemSyncAccessHandle`, which is synchronous (what
//! [`SyncFile`] needs) and exists only in a dedicated worker. Such a handle is exclusive: while
//! one is open on a file nobody else can open the file, remove it, or open another handle. So:
//!
//! - One [`OpfsFile`] per name is alive at a time, found again through a registry (per directory,
//!   per thread) for as long as anything holds it, and its handle closes when the last holder
//!   drops it. Opening a directory twice in a worker shares the registry, so a store that was
//!   closed and opened again finds its handles, or finds them released.
//! - [`BlobFiles::remove`] of a file still held is deferred: the file is marked, and removed when
//!   its handle closes.
//!
//! Follows `sqlite_rs::web` and `big_hive_web`: handles are `!Send` and wrapped once in
//! [`SendWrapper`] (it panics if touched from another thread); one thread runs everything. The
//! node worker's leader Web Lock (taken by the worker's start-up, before any OPFS access) is what
//! keeps a second worker from opening the same directory; a second opener that gets past it fails
//! with [`io::ErrorKind::ResourceBusy`] when the browser refuses its handle.
//!
//! Where OPFS is not usable (no secure context, not a dedicated worker) [`OpfsFiles::open`] fails
//! with [`io::ErrorKind::Unsupported`]; there is no fallback to memory.
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;

use iroh_blobs::store::mem::PersistFuture;
use iroh_blobs::store::mem::SyncFile;
use js_sys::Reflect;
use send_wrapper::SendWrapper;
use wasm_bindgen::JsCast;
use wasm_bindgen::JsValue;
use wasm_bindgen_futures::JsFuture;
use web_sys::FileSystemDirectoryHandle;
use web_sys::FileSystemFileHandle;
use web_sys::FileSystemGetDirectoryOptions;
use web_sys::FileSystemGetFileOptions;
use web_sys::FileSystemReadWriteOptions;
use web_sys::FileSystemSyncAccessHandle;
use web_sys::StorageManager;

use crate::files::BlobFiles;
use crate::files::FileKind;

fn js_property(target: &JsValue, name: &str) -> JsValue {
    Reflect::get(target, &JsValue::from_str(name)).expect("a JS object has properties")
}

/// An OPFS failure as an `io::Error` with the closest kind.
fn io_error(error: JsValue) -> io::Error {
    let name = js_property(&error, "name").as_string().unwrap_or_default();
    let message = js_property(&error, "message")
        .as_string()
        .unwrap_or_else(|| format!("{error:?}"));
    let kind = match name.as_str() {
        "NotFoundError" => io::ErrorKind::NotFound,
        // an exclusive handle is open elsewhere
        "NoModificationAllowedError" | "InvalidStateError" => io::ErrorKind::ResourceBusy,
        "QuotaExceededError" => io::ErrorKind::StorageFull,
        "NotAllowedError" | "SecurityError" => io::ErrorKind::PermissionDenied,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, format!("{name}: {message}"))
}

#[derive(Default)]
struct Inner {
    open: HashMap<(u64, FileKind), Weak<OpfsFile>>,
    /// Removed while held: the file goes when its handle closes.
    doomed: HashSet<(u64, FileKind)>,
}

struct Directory {
    handle: SendWrapper<FileSystemDirectoryHandle>,
    inner: Mutex<Inner>,
}

impl Directory {
    fn live(&self, name: (u64, FileKind)) -> Option<Arc<OpfsFile>> {
        self.inner
            .lock()
            .expect("directory lock poisoned")
            .open
            .get(&name)
            .and_then(Weak::upgrade)
    }

    async fn remove_entry(&self, name: (u64, FileKind)) -> io::Result<()> {
        match JsFuture::from(self.handle.remove_entry(&name.1.file_name(name.0))).await {
            Ok(_) => Ok(()),
            Err(error) => match io_error(error) {
                error if error.kind() == io::ErrorKind::NotFound => Ok(()),
                error => Err(error),
            },
        }
    }
}

thread_local! {
    /// The directories opened in this worker, by name.
    static DIRECTORIES: RefCell<HashMap<String, Arc<Directory>>> = RefCell::default();
}

/// A file on OPFS, held through its synchronous access handle.
struct OpfsFile {
    name: (u64, FileKind),
    handle: SendWrapper<FileSystemSyncAccessHandle>,
    directory: Arc<Directory>,
}

impl fmt::Debug for OpfsFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpfsFile")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl Drop for OpfsFile {
    fn drop(&mut self) {
        self.handle.close();
        let doomed = {
            let mut inner = self
                .directory
                .inner
                .lock()
                .expect("directory lock poisoned");
            inner.open.remove(&self.name);
            inner.doomed.remove(&self.name)
        };
        if doomed {
            let directory = Arc::clone(&self.directory);
            let name = self.name;
            // A failed removal is a storage fault: it panics the worker (as `big_hive_web` does).
            wasm_bindgen_futures::spawn_local(async move {
                directory
                    .remove_entry(name)
                    .await
                    .expect("a deferred removal of a released file succeeds");
            });
        }
    }
}

impl SyncFile for OpfsFile {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        let options = FileSystemReadWriteOptions::new();
        options.set_at(offset as f64);
        let read = self
            .handle
            .read_with_u8_array_and_options(buf, &options)
            .map_err(io_error)?;
        Ok(read as usize)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        let mut done = 0;
        while done < buf.len() {
            let options = FileSystemReadWriteOptions::new();
            options.set_at((offset + done as u64) as f64);
            let written = self
                .handle
                .write_with_u8_array_and_options(&buf[done..], &options)
                .map_err(io_error)? as usize;
            if written == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            done += written;
        }
        Ok(())
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.handle.get_size().map_err(io_error)? as u64)
    }

    fn flush(&self) -> io::Result<()> {
        self.handle.flush().map_err(io_error)
    }
}

/// See the [module docs](self).
#[derive(Clone)]
pub struct OpfsFiles {
    directory: Arc<Directory>,
    persisted: bool,
}

impl fmt::Debug for OpfsFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpfsFiles")
            .field("persisted", &self.persisted)
            .finish_non_exhaustive()
    }
}

impl OpfsFiles {
    /// Opens (creating it) the directory `directory` under the OPFS root, and records whether the
    /// browser has made the origin's storage persistent (`navigator.storage.persisted()`) in
    /// [`Self::persisted`]. Asking for persistence (`navigator.storage.persist()`) is not possible
    /// here: only a window has it, so the page asks and the store only reports. A store that is not
    /// persistent works all the same: an eviction is found by
    /// [`FilePersistence::open`](crate::FilePersistence::open).
    pub async fn open(directory: &str) -> io::Result<Self> {
        let unsupported =
            |why: &str| io::Error::new(io::ErrorKind::Unsupported, format!("OPFS: {why}"));
        let global = js_sys::global();
        // The class exists only in a dedicated worker.
        if !Reflect::has(&global, &JsValue::from_str("FileSystemSyncAccessHandle"))
            .expect("the global is an object")
        {
            return Err(unsupported(
                "synchronous access handles exist only in a dedicated worker",
            ));
        }
        let storage = js_property(&js_property(&global, "navigator"), "storage");
        if storage.is_undefined() {
            return Err(unsupported(
                "there is no storage manager (not a secure context)",
            ));
        }
        let storage: StorageManager = storage.unchecked_into();
        let persisted = JsFuture::from(storage.persisted().map_err(io_error)?)
            .await
            .map_err(io_error)?
            == JsValue::TRUE;
        if let Some(open) =
            DIRECTORIES.with(|directories| directories.borrow().get(directory).cloned())
        {
            return Ok(Self {
                directory: open,
                persisted,
            });
        }
        let root: FileSystemDirectoryHandle = JsFuture::from(storage.get_directory())
            .await
            .map_err(io_error)?
            .unchecked_into();
        let options = FileSystemGetDirectoryOptions::new();
        options.set_create(true);
        let handle: FileSystemDirectoryHandle =
            JsFuture::from(root.get_directory_handle_with_options(directory, &options))
                .await
                .map_err(io_error)?
                .unchecked_into();
        let opened = Arc::new(Directory {
            handle: SendWrapper::new(handle),
            inner: Mutex::default(),
        });
        DIRECTORIES.with(|directories| {
            directories
                .borrow_mut()
                .insert(directory.to_owned(), Arc::clone(&opened));
        });
        Ok(Self {
            directory: opened,
            persisted,
        })
    }

    /// Whether the browser has made the origin's storage persistent (it will not evict it under
    /// pressure). Read once, at [`Self::open`].
    pub fn persisted(&self) -> bool {
        self.persisted
    }
}

impl BlobFiles for OpfsFiles {
    fn open(&self, id: u64, kind: FileKind) -> PersistFuture<'_, io::Result<Arc<dyn SyncFile>>> {
        Box::pin(SendWrapper::new(async move {
            let name = (id, kind);
            if let Some(live) = self.directory.live(name) {
                let live: Arc<dyn SyncFile> = live;
                return Ok(live);
            }
            let options = FileSystemGetFileOptions::new();
            options.set_create(true);
            let file: FileSystemFileHandle = JsFuture::from(
                self.directory
                    .handle
                    .get_file_handle_with_options(&kind.file_name(id), &options),
            )
            .await
            .map_err(io_error)?
            .unchecked_into();
            let handle: FileSystemSyncAccessHandle =
                JsFuture::from(file.create_sync_access_handle())
                    .await
                    .map_err(io_error)?
                    .unchecked_into();
            let file = Arc::new(OpfsFile {
                name,
                handle: SendWrapper::new(handle),
                directory: Arc::clone(&self.directory),
            });
            self.directory
                .inner
                .lock()
                .expect("directory lock poisoned")
                .open
                .insert(name, Arc::downgrade(&file));
            let file: Arc<dyn SyncFile> = file;
            Ok(file)
        }))
    }

    fn remove(&self, id: u64, kind: FileKind) -> PersistFuture<'_, io::Result<()>> {
        Box::pin(SendWrapper::new(async move {
            let name = (id, kind);
            if self.directory.live(name).is_some() {
                self.directory
                    .inner
                    .lock()
                    .expect("directory lock poisoned")
                    .doomed
                    .insert(name);
                return Ok(());
            }
            self.directory.remove_entry(name).await
        }))
    }

    fn list(&self) -> PersistFuture<'_, io::Result<Vec<(u64, FileKind)>>> {
        Box::pin(SendWrapper::new(async move {
            let keys = self.directory.handle.keys();
            let mut found = Vec::new();
            loop {
                let step = JsFuture::from(keys.next().map_err(io_error)?)
                    .await
                    .map_err(io_error)?;
                if js_property(&step, "done") == JsValue::TRUE {
                    return Ok(found);
                }
                if let Some(name) = js_property(&step, "value").as_string()
                    && let Some(file) = FileKind::parse(&name)
                {
                    found.push(file);
                }
            }
        }))
    }
}
