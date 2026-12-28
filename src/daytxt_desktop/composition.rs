//! Desktop composition root: native built-ins linked by this shell plus every package in
//! the package directory, read statically (manifest and digest from the component bytes,
//! never by running the guest) and activated on Wasmtime (ADR 018 §7).
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use clay_store::OrderedStore;
pub use daytxt_core::CompositionRuntime;
use daytxt_native::PackageFiles;

/// The app's data directory: `$XDG_DATA_HOME/daytxt` (falling back to `~/.local/share`).
fn data_directory() -> Option<PathBuf> {
    let base = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/share"))
        })?;
    Some(base.join("daytxt"))
}

/// The directory scanned for package files: `DAYTXT_PACKAGE_DIR`, else
/// `<data directory>/packages`.
fn package_directory() -> Option<PathBuf> {
    if let Some(directory) = std::env::var_os("DAYTXT_PACKAGE_DIR") {
        return Some(PathBuf::from(directory));
    }
    Some(data_directory()?.join("packages"))
}

/// Open the durable store: the SQLite file named by `DAYTXT_STORE_PATH`, else
/// `<data directory>/store.sqlite`.
pub async fn open_store() -> Result<clay_store::SqliteStore, String> {
    let path = match std::env::var_os("DAYTXT_STORE_PATH") {
        Some(path) => PathBuf::from(path),
        None => data_directory()
            .ok_or("no DAYTXT_STORE_PATH, XDG_DATA_HOME or HOME to place the store under")?
            .join("store.sqlite"),
    };
    daytxt_native::open_store(&path).await
}

/// `<name>` of a `<name>.manifest.json` path.
fn manifest_package_name(path: &Path) -> Option<&str> {
    path.file_name()?.to_str()?.strip_suffix(".manifest.json")
}

/// Read every package in the package directory. A missing directory installs nothing; an
/// unreadable or unpaired entry is reported per entry and never stops the shell.
///
/// STAND-IN until `big_cartridges` delivers manifests: a package is the sibling files
/// `<name>.manifest.json` and `<name>.component.wasm`, discovered by the manifest.
pub(crate) fn scan_packages() -> (Vec<PackageFiles>, Vec<String>) {
    let Some(directory) = package_directory() else {
        return (Vec::new(), Vec::new());
    };
    let entries = match std::fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(_) if !directory.exists() => return (Vec::new(), Vec::new()),
        Err(error) => {
            return (
                Vec::new(),
                vec![format!(
                    "cannot scan package directory {}: {error}",
                    directory.display()
                )],
            );
        }
    };
    let mut paths: Vec<PathBuf> = entries
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.is_file() && manifest_package_name(path).is_some())
        .collect();
    paths.sort();
    let mut packages = Vec::new();
    let mut errors = Vec::new();
    for path in paths {
        let component = path.with_file_name(format!(
            "{}.component.wasm",
            manifest_package_name(&path).expect("filtered to manifest files")
        ));
        let read = |path: &Path| {
            std::fs::read(path).map_err(|error| format!("cannot read {}: {error}", path.display()))
        };
        match read(&path).and_then(|manifest_json| {
            Ok(PackageFiles {
                origin: path.display().to_string(),
                manifest_json,
                component: read(&component)?,
            })
        }) {
            Ok(files) => packages.push(files),
            Err(error) => errors.push(error),
        }
    }
    (packages, errors)
}

/// Assemble the desktop composition over `store`, its packages on Wasmtime, with no node: no
/// micro has a way to call one. Tests build this; the app uses [`hosted_runtime`].
#[cfg(test)]
pub async fn desktop_runtime<St: OrderedStore + Send + Sync + 'static>(
    store: Arc<St>,
) -> Result<CompositionRuntime, clay_store::StoreError> {
    let (packages, errors) = scan_packages();
    assemble(
        store,
        daytxt_native::wasmtime_engine(daytxt_native::standalone_wasmtime()),
        packages,
        errors,
    )
    .await
}

/// [`desktop_runtime`] on the desktop's node: the one `day` uses (`DAY_NODE`, else the platform
/// data directory, resolved as `day` does), served on its socket so `day` reaches it.
pub async fn hosted_runtime<St: OrderedStore + Send + Sync + 'static>(
    store: Arc<St>,
) -> Result<CompositionRuntime, String> {
    let root = match std::env::var_os("DAY_NODE") {
        Some(root) => PathBuf::from(root),
        None => day_node::NodeDir::default_root()
            .map_err(|error| format!("cannot place the node: {error:#}"))?,
    };
    // Pairing tickets sit in the app's data directory.
    let data_directory =
        data_directory().ok_or("no XDG_DATA_HOME or HOME to place the app's files under")?;
    std::fs::create_dir_all(&data_directory)
        .map_err(|error| format!("cannot create {}: {error}", data_directory.display()))?;
    let (packages, errors) = scan_packages();
    let runtime = daytxt_native::hosted_runtime(
        store,
        packages,
        errors,
        daytxt_native::wasmtime_engine(daytxt_native::standalone_wasmtime()),
        daytxt_native::NodeHost {
            root,
            serve: true,
            pairing_directories: vec![data_directory],
        },
    )
    .await?;
    // The layout's arrangement is written by clicking its toggles, which an agent cannot do to a
    // native window. `DAYTXT_LAYOUT_SHOW=layout,slides` seeds the arrangement it starts with; a
    // name without a dot is shorthand for `dayframe.<name>`, as in `DAYTXT_SHELL_OPEN`.
    if let Ok(visible) = std::env::var("DAYTXT_LAYOUT_SHOW") {
        let visible: Vec<String> = visible
            .split(',')
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(|id| {
                if id.contains('.') {
                    id.to_owned()
                } else {
                    format!("dayframe.{id}")
                }
            })
            .collect();
        runtime.documents().mock_documents().seed(
            clay_docs::FacetRoute {
                document: format!("{}-config", micro_layout_manifest::CONFIG_NAME),
                branch: "main".into(),
                tag: micro_layout_manifest::CONFIG_TAG.into(),
                key_id: micro_layout_manifest::CONFIG_KEY.into(),
            },
            serde_json::json!({ "visible": visible }),
        );
    }
    Ok(runtime)
}

/// The composition of `packages` run by `engine`: the engine the packages run on is the
/// composition root's choice (see `daytxt_native::PackageEngine`). No micro has a way to call a
/// node.
#[cfg(test)]
pub(crate) async fn assemble<St: OrderedStore + Send + Sync + 'static>(
    store: Arc<St>,
    engine: impl daytxt_native::PackageEngine,
    packages: Vec<PackageFiles>,
    errors: Vec<String>,
) -> Result<CompositionRuntime, clay_store::StoreError> {
    daytxt_native::native_runtime(store, Vec::new(), packages, &[], errors, engine, &|_| None).await
}

#[cfg(test)]
mod tests {
    use clay_guest_session::capabilities::RowAttachment;
    use clay_host::MicroState;
    use clay_mdk::Collection;
    use clay_mdk::MicroId;
    use micro_settings_manifest::Section;

    use super::*;

    // The package directory must install the Wasmtime counter (and the lab, layout and theme-lab packages)
    // beside the shell's native built-ins, and its manifest-declared section must be there before the
    // guest ever runs.
    #[tokio::test(flavor = "current_thread")]
    async fn desktop_runtime_installs_the_counter_section_from_its_package_manifest() {
        let runtime = desktop_runtime(std::sync::Arc::new(clay_store::MemoryStore::new()))
            .await
            .unwrap();
        assert!(
            runtime.installation_errors.is_empty(),
            "{:?}",
            runtime.installation_errors
        );
        let micros: Vec<&str> = runtime.micros().iter().map(MicroId::as_str).collect();
        assert_eq!(
            micros,
            [
                "did:example:clay-local/dayframe.shell",
                "did:example:clay-local/dayframe.settings",
                "did:example:clay-local/dayframe.toolbar",
                "did:example:clay-local/dayframe.sample",
                "did:example:clay-local/dayframe.lifecycle",
                "did:example:clay-local/dayframe.counter",
                "did:example:clay-local/dayframe.intxt",
                "did:example:clay-local/dayframe.lab",
                "did:example:clay-local/dayframe.layout",
                "did:example:clay-local/dayframe.slides",
                "did:example:clay-local/dayframe.theme-lab"
            ]
        );
        let mut key = Vec::new();
        ciborium::into_writer(micro_counter_manifest::ID, &mut key).unwrap();
        let row = runtime
            .collection(&clay_mdk::CollectionId::minted_for(
                &clay_mdk::LexRef::literal(micro_settings_manifest::SECTIONS),
            ))
            .unwrap()
            .get(&key)
            .unwrap()
            .value
            .unwrap();
        assert!(matches!(
            row.attachments.as_slice(),
            [RowAttachment::Endpoint(endpoint)]
                if endpoint.micro.as_str() == MicroId::local(micro_counter_manifest::ID).as_str()
        ));
        // A discovered package is admitted disabled; nothing auto-enables it.
        assert_eq!(
            runtime.state(&MicroId::local(micro_counter_manifest::ID)),
            MicroState::Disabled
        );
        runtime.host().close();
    }

    // Redeeming the counter's section starts the Wasmtime guest, and releasing it lets the
    // supervisor close the guest again.
    #[tokio::test(flavor = "current_thread")]
    async fn redeeming_the_counter_section_runs_the_guest_only_while_held() {
        let runtime = desktop_runtime(std::sync::Arc::new(clay_store::MemoryStore::new()))
            .await
            .unwrap();
        let counter = MicroId::local(micro_counter_manifest::ID);
        // Packages are admitted disabled; enable through the install datum, which the reconciler
        // applies once the composition serves.
        // Before serving, nothing drives the persister, so the acknowledgement is dropped.
        drop(runtime.set_enabled(&counter, true));
        tokio::task::LocalSet::new()
            .run_until(async {
                let serving = runtime.serve();
                tokio::pin!(serving);
                let scenario = async {
                    let shell = runtime.host().start("test-observer");
                    let (sections, feed) = Collection::<String, Section>::observe(
                        runtime.host(),
                        &shell,
                        runtime.supervisor().activator(),
                        runtime.inputs(),
                        &runtime
                            .collection(&clay_mdk::CollectionId::minted_for(
                                &clay_mdk::LexRef::literal(micro_settings_manifest::SECTIONS),
                            ))
                            .unwrap(),
                    )
                    .unwrap();
                    tokio::task::spawn_local(feed);
                    let mut changes = sections.clone();
                    while sections.rows().unwrap().len() < 2 {
                        changes.changed().await.unwrap();
                    }
                    let rows = sections.rows().unwrap();
                    let row = rows
                        .iter()
                        .find(|row| row.key == micro_counter_manifest::ID)
                        .unwrap();
                    let detail = row.links[row.value.detail.index()]
                        .redeem_presentation(None)
                        .await
                        .unwrap();
                    assert_eq!(runtime.state(&counter), MicroState::Active);
                    assert!(detail.component().is_ok());
                    drop(detail);
                    runtime
                        .supervisor()
                        .changes()
                        .wait_for(|_| runtime.state(&counter) == MicroState::Idle)
                        .await
                        .unwrap();
                };
                tokio::select! {
                    () = &mut serving => panic!("the composition stopped before shutdown"),
                    () = scenario => {}
                }
                runtime.request_shutdown();
                serving.await;
            })
            .await;
    }
}
