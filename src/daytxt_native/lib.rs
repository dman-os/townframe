//! Native-engine half of the daytxt composition root, shared by the desktop and mobile
//! shells: the linked built-in micros, the Wasmtime package factory, the SQLite store and the
//! demo seed (ADR 018 §7). A shell supplies only what differs per platform: where the store
//! file lives and where package bytes come from (a scanned directory on desktop, the APK's
//! assets on Android).

use clay_dioxus_kit::ThemeMode;
use clay_dioxus_kit::ThemeRoot;
use clay_docs::FacetRoute;
use clay_guest_session::egress::DispatchEgress;
use clay_host::Factory;
use clay_mdk::host::CapabilityPublication;
use clay_mdk::host::CollectionBindings;
use clay_mdk::host::Resources;
use clay_mdk::host::factory;
use clay_store::OrderedStore;
#[cfg(any(feature = "blitz", feature = "wry"))]
use daytxt_core::Application;
pub use daytxt_core::CompositionRuntime;
#[cfg(any(feature = "blitz", feature = "wry"))]
use daytxt_core::HostInputs;
#[cfg(any(feature = "blitz", feature = "wry"))]
use daytxt_core::Insets;
use daytxt_core::InstalledMicro;
use dioxus::prelude::*;
use std::future::Future;
use std::path::Path;
use std::path::PathBuf;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;

/// The discovered packages the first boot that admits them records as enabled, so they run
/// without a click in Settings: any other package stays disabled until a user enables it (see
/// [`InstalledMicro::enabled_on_admission`]). The theme lab is the app's own editor for the
/// theme, which a user must be able to reach to repair a theme that made the app unusable.
const ENABLED_ON_ADMISSION: &[&str] = &[micro_theme_lab_manifest::ID];

/// One package as the shell found it: the `<name>.manifest.json` sidecar text and the guest
/// component bytes it describes.
// STAND-IN until `big_plugs` delivers manifests.
#[derive(Clone)]
pub struct PackageFiles {
    /// Where the shell found it, for installation error messages.
    pub origin: String,
    pub manifest_json: Vec<u8>,
    pub component: Vec<u8>,
}

/// The shell's native built-ins. The shell micro is the frame: eager, and locked because nothing
/// is usable without it. Settings is an on-demand panel: home lists its declared row, and
/// opening it starts it. Toolbar is on-demand: its sidebar panel row starts it when the sidebar
/// mounts it. Sample is eager so its section is written at boot. The lifecycle controls are the
/// composition's own Settings section. Collection access is resolved
/// by the composition from each manifest's requests and configuration, not hand-written here.
fn native_micros() -> Vec<InstalledMicro> {
    let shell = clay_mdk::MicroId::local(micro_shell_manifest::ID);
    vec![
        InstalledMicro {
            eager: true,
            locked: true,
            ..InstalledMicro::new(
                shell.clone(),
                micro_shell_manifest::sidecar(),
                |id, resources, bindings| {
                    factory(
                        resources,
                        id,
                        micro_shell_manifest::manifest(),
                        bindings,
                        micro_shell::activate,
                    )
                },
            )
        },
        InstalledMicro {
            enabled_on_admission: true,
            ..InstalledMicro::new(
                clay_mdk::MicroId::local(micro_settings_manifest::ID),
                micro_settings_manifest::sidecar(),
                |id, resources, bindings| {
                    factory(
                        resources,
                        id,
                        micro_settings_manifest::manifest(),
                        bindings,
                        micro_settings::activate,
                    )
                },
            )
        },
        InstalledMicro {
            enabled_on_admission: true,
            ..InstalledMicro::new(
                clay_mdk::MicroId::local(micro_toolbar_manifest::ID),
                micro_toolbar_manifest::sidecar(),
                |id, resources, bindings| {
                    factory(
                        resources,
                        id,
                        micro_toolbar_manifest::manifest(),
                        bindings,
                        micro_toolbar::activate,
                    )
                },
            )
        },
        InstalledMicro {
            eager: true,
            enabled_on_admission: true,
            ..InstalledMicro::new(
                clay_mdk::MicroId::local(micro_sample::ID),
                micro_sample::sidecar(),
                |id, resources, bindings| {
                    factory(
                        resources,
                        id,
                        micro_sample::manifest(),
                        bindings,
                        micro_sample::activate,
                    )
                },
            )
        },
        daytxt_core::lifecycle::micro(),
    ]
}

/// Open the durable store at `path`, creating a missing parent directory. Failing here is an
/// external error (an unwritable disk, a corrupt file) that the launcher shows instead of a
/// shell.
pub async fn open_store(path: &Path) -> Result<clay_store::SqliteStore, String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| format!("cannot create {}: {error}", parent.display()))?;
    }
    // A `Database` keeps its runtime (and so the sqlite workers) alive.
    let database = sqlite_rs::SqliteRuntime::new(sqlite_rs::RuntimeConfig::default()).database(
        path,
        &[],
        "_daytxt_shell_unused",
    );
    clay_store::SqliteStore::open(database)
        .await
        .map_err(|error| format!("cannot open the store at {}: {error}", path.display()))
}

/// Turns a package's identity, manifest and bytes into a supervisor factory: the engine the
/// packages run on is the composition root's choice (Wasmtime natively, Wasmi in tests).
pub trait PackageEngine:
    Fn(
        Resources,
        clay_mdk::MicroId,
        clay_mdk::MicroManifest,
        CollectionBindings,
        Option<Arc<dyn DispatchEgress>>,
        Vec<u8>,
    ) -> Rc<dyn Factory<CapabilityPublication>>
    + Clone
    + 'static
{
}

impl<F> PackageEngine for F where
    F: Fn(
            Resources,
            clay_mdk::MicroId,
            clay_mdk::MicroManifest,
            CollectionBindings,
            Option<Arc<dyn DispatchEgress>>,
            Vec<u8>,
        ) -> Rc<dyn Factory<CapabilityPublication>>
        + Clone
        + 'static
{
}

/// Where Wasmtime keeps compiled guests; see `clay_rt_wasmtime::set_component_cache_directory`.
pub use clay_mdk::host::set_component_cache_directory;

/// The Wasmtime [`PackageEngine`], what both native shells run packages on, over the engine the
/// composition root hands it: the node's one wasmtime engine, shared with nodules
/// (`wasm_rt_wasmtime::WasmtimeRuntime::wasmtime_engine`, through [`clay_mdk::host::WasmEngine`]).
pub fn wasmtime_engine(engine: clay_mdk::host::WasmEngine) -> impl PackageEngine {
    move |resources: Resources,
          id: clay_mdk::MicroId,
          manifest: clay_mdk::MicroManifest,
          bindings: CollectionBindings,
          egress: Option<Arc<dyn DispatchEgress>>,
          bytes: Vec<u8>| {
        let engine = engine.clone();
        clay_mdk::host::wasm_factory(resources, id, manifest, bindings, egress, move || {
            let (engine, bytes) = (engine.clone(), bytes.clone());
            async move { clay_mdk::host::WasmPackage::from_bytes(&engine, bytes).await }
        })
    }
}

/// An engine for a shell that runs micros and no node: built from the same configuration as the
/// node's (`wasm_rt_wasmtime::engine_config`), so the micros see identical limits. A shell that
/// hosts a node passes that node's engine to [`wasmtime_engine`] instead, so the two share one.
pub fn standalone_wasmtime() -> clay_mdk::host::WasmEngine {
    let engine = wasm_rt_wasmtime::wasmtime::Engine::new(&wasm_rt_wasmtime::engine_config())
        .expect("the node's engine config is valid");
    clay_mdk::host::WasmEngine::new(engine).expect("the node's engine can host micros")
}

/// The `dispatch.local` egress a composition holds for a micro, by its id text (`<did>/<name>`):
/// `None` for a micro with no node access. A host with no node answers `None` for
/// every micro, so none can call a node method (Clay on the node §3).
pub type MicroEgresses<'a> = &'a dyn Fn(&str) -> Option<Arc<dyn DispatchEgress>>;

/// Parse each package and make it a catalog entry run by `engine`. An unparseable package is
/// reported per entry and never stops the shell.
fn package_micros(
    packages: Vec<PackageFiles>,
    cartridges: &[clay_node::CartridgeMicro],
    engine: impl PackageEngine,
    egresses: MicroEgresses<'_>,
) -> (Vec<InstalledMicro>, Vec<String>) {
    let mut installed = Vec::new();
    let mut errors = Vec::new();
    // A discovered package is admitted disabled until a user enables it (a stored install datum
    // always wins over this). `DAYTXT_ENABLE_MICROS=all` admits every package enabled instead,
    // for a development or verification run on a fresh store, where nothing may be clicked.
    let enable_all = std::env::var("DAYTXT_ENABLE_MICROS").is_ok_and(|value| value == "all");
    // Only a component loaded from the node's catalog may use its credentials. A name can
    // select which bundled package to replace; it cannot select an actor or a capability.
    let mut loaded = Vec::new();
    for cartridge in cartridges {
        let (namespace, _) = cartridge
            .micro
            .split_once('/')
            .expect("a cartridge id is <did>/<name>");
        match clay_mdk::package::Package::from_json(
            namespace,
            &cartridge.manifest_json,
            cartridge.component.clone(),
        ) {
            Ok(package) => {
                assert_eq!(
                    package.id().as_str(),
                    cartridge.micro,
                    "the catalog builds the sidecar from the envelope"
                );
                loaded.push((package, Some(cartridge.micro.as_str())));
            }
            Err(error) => errors.push(format!("cartridge {}: {error}", cartridge.micro)),
        }
    }
    let replaced: std::collections::BTreeSet<_> = loaded
        .iter()
        .map(|(package, _)| package.sidecar().id.clone())
        .collect();
    let bundled = packages.into_iter().filter_map(|files| {
        match clay_mdk::package::Package::from_json(
            clay_mdk::LOCAL_NAMESPACE,
            &files.manifest_json,
            files.component,
        ) {
            Ok(package) => (!replaced.contains(&package.sidecar().id)).then_some((package, None)),
            Err(error) => {
                errors.push(format!("{}: {error}", files.origin));
                None
            }
        }
    });
    for (package, node_id) in bundled.chain(loaded) {
        let sidecar = package.sidecar().clone();
        let bytes = package.bytes().to_vec();
        let egress = node_id.and_then(egresses);
        let engine = engine.clone();
        installed.push(InstalledMicro {
            enabled_on_admission: enable_all
                || ENABLED_ON_ADMISSION
                    .iter()
                    .any(|id| *package.id() == clay_mdk::MicroId::local(id)),
            ..InstalledMicro::new(
                package.id().clone(),
                sidecar.clone(),
                move |id, resources, bindings| {
                    engine(
                        resources,
                        id,
                        sidecar.manifest,
                        bindings,
                        egress.clone(),
                        bytes,
                    )
                },
            )
        });
    }
    (installed, errors)
}

/// Assemble the native composition over `store` with bundled `packages` and published
/// `cartridges` installed beside the linked built-ins and `node_micros`, the built-ins that hold
/// the operator's port and so exist only where a node does. Only a micro loaded from `cartridges`
/// receives the node egress of its full published id. `package_errors` are the shell's own
/// discovery failures (an unreadable directory, a missing asset), reported beside the parse
/// failures. Async because durable collections load before they report bootstrap, which parks
/// on a disk-backed store.
pub async fn native_runtime<St: OrderedStore + Send + Sync + 'static>(
    store: Arc<St>,
    node_micros: Vec<InstalledMicro>,
    packages: Vec<PackageFiles>,
    cartridges: &[clay_node::CartridgeMicro],
    package_errors: Vec<String>,
    engine: impl PackageEngine,
    egresses: MicroEgresses<'_>,
) -> Result<CompositionRuntime, clay_store::StoreError> {
    let mut installed = native_micros();
    installed.extend(node_micros);
    let (packages, errors) = package_micros(packages, cartridges, engine, egresses);
    installed.extend(packages);
    let mut runtime = CompositionRuntime::new(store, installed).await?;
    runtime.installation_errors.extend(package_errors);
    runtime.installation_errors.extend(errors);
    micro_sample::seed_mock_defaults(runtime.documents());
    // Demo seed for the counter package: start its config at zero so the guest renders its
    // value instead of the absent-config notice.
    runtime.documents().mock_documents().seed(
        FacetRoute {
            document: "counter-config".into(),
            branch: "main".into(),
            tag: micro_counter_manifest::CONFIG_TAG.into(),
            key_id: micro_counter_manifest::CONFIG_KEY.into(),
        },
        serde_json::json!(0),
    );
    Ok(runtime)
}

/// Builds the runtime for [`Shell`]; the shell supplies the store location and package source.
pub type RuntimeLoader =
    Callback<(), Pin<Box<dyn Future<Output = Result<CompositionRuntime, String>>>>>;

/// What a GUI host says about its node; everything else about hosting one is the same on every
/// platform (see [`hosted_runtime`]).
pub struct NodeHost {
    /// The node's directory (see `day_node::NodeDir`): the one `day` uses on a desktop, the app's
    /// own data directory on Android.
    pub root: PathBuf,
    /// Whether the holder serves the node's socket so `day` can reach it (see
    /// `clay_node::NodeConfig::serve`): a desktop does, Android has no second process.
    pub serve: bool,
    /// Directories holding `bootstrap.txt`, the endpoint tickets of the nodes this host dials,
    /// one per line. The node's own ticket is written to
    /// `node-address.txt` in each, for the operator to put in the other node's bootstrap list.
    pub pairing_directories: Vec<PathBuf>,
}

/// Installs a bundled package that declares node access as a cartridge of this node, with the
/// access its manifest crate declares and nothing granted. Only a cartridge has an actor on the
/// node, so this is what lets a bundled micro call it at all; a package with no declared node
/// access stays a bundled package. A cartridge already installed at this version is left as it
/// is, so calling this on every start is safe (see [`clay_node::Operator::install_package`]).
///
/// With `grant_all` (the `DAYTXT_GRANT_MICROS=all` development seed, which stands in for a
/// consent panel the native shell does not render yet) it also grants each installed cartridge
/// everything its declaration covers that a panel grants as a whole: the drawer steward, methods
/// and network targets. Drawers are granted one by one on the web and datum kinds ride their
/// drawers, so neither is granted here.
async fn install_bundled(
    operator: &clay_node::Operator,
    files: &PackageFiles,
    grant_all: bool,
) -> Result<(), String> {
    use big_cartridges_core::config::GrantBody;
    use big_cartridges_core::config::GrantKey;
    use big_cartridges_core::protocol::SetCartridgeGrant;

    let sidecar: serde_json::Value = match serde_json::from_slice(&files.manifest_json) {
        Ok(sidecar) => sidecar,
        // The package loop reports an unparseable sidecar as this package's installation error.
        Err(_) => return Ok(()),
    };
    let Some(id) = sidecar.get("id").and_then(serde_json::Value::as_str) else {
        return Ok(());
    };
    let (permbinds, uses) = match id {
        micro_lab_manifest::ID => {
            let access = micro_lab_manifest::node_access();
            (access.permbinds, access.uses)
        }
        micro_intxt_manifest::ID => {
            let access = micro_intxt_manifest::node_access();
            (access.permbinds, access.uses)
        }
        micro_slides_manifest::ID => {
            let access = micro_slides_manifest::node_access();
            (access.permbinds, access.uses)
        }
        _ => return Ok(()),
    };
    let mut grants = Vec::new();
    if grant_all {
        for permbind in permbinds.values() {
            match permbind {
                big_cartridges_core::Permbind::UnstableDrawerSteward(_) => {
                    grants.push((GrantKey::UnstableDrawerSteward, GrantBody::present()));
                }
                big_cartridges_core::Permbind::Method(method) => {
                    grants.push((
                        GrantKey::Method(method.nsid.to_string()),
                        GrantBody::present(),
                    ));
                }
                big_cartridges_core::Permbind::Net(net) => {
                    let target = net.target().map_err(|error| {
                        format!(
                            "{} declares an invalid network target: {}",
                            files.origin, error.0
                        )
                    })?;
                    grants.push((GrantKey::Net(target), GrantBody::present()));
                }
                big_cartridges_core::Permbind::Drawers(_)
                | big_cartridges_core::Permbind::Datum(_)
                | big_cartridges_core::Permbind::Unknown(_) => {}
            }
        }
        // Steward last, matching the access panel's batch order.
        grants.sort_by_key(|(grant, _)| *grant == GrantKey::UnstableDrawerSteward);
    }
    let cartridge = operator
        .install_package(
            &files.manifest_json,
            files.component.clone(),
            permbinds,
            uses,
        )
        .await
        .map_err(|error| format!("installing {} on the node: {error:#}", files.origin))?;
    for (grant, value) in grants {
        operator
            .call(SetCartridgeGrant {
                cartridge_id: cartridge.clone(),
                grant,
                value: Some(value),
            })
            .await
            .map_err(|error| format!("granting {} on the node: {error}", files.origin))?;
    }
    Ok(())
}

/// The datum kinds the hosted node boots with: the shell's own, which the browser host registers
/// too. An installed cartridge brings its own kinds beside them.
fn shell_schemas() -> Arc<big_cabinet::SchemaRepo> {
    Arc::new(
        big_cabinet::SchemaRepo::open([daytxt_views::registration()])
            .expect("the shell's schemas compile"),
    )
}

/// [`native_runtime`] on the node `host` describes: finds or becomes the holder of the node in
/// `host.root` (booted once for the process, and living as long as it does: there is no hook
/// that could stop it in order, and the OS reclaims the process), installs the bundled packages
/// that declare node access as cartridges of that node, and loads its enabled cartridge micros
/// with the handles the node minted for them. `DAYTXT_GRANT_MICROS=all` grants those bundled
/// cartridges everything they declare as a whole, a development seed in place of the consent
/// panel; without it nothing is granted. A node that cannot boot is an error the launcher shows,
/// including one held by another process: attaching to a running node is not built.
pub async fn hosted_runtime<St: OrderedStore + Send + Sync + 'static>(
    store: Arc<St>,
    packages: Vec<PackageFiles>,
    package_errors: Vec<String>,
    engine: impl PackageEngine,
    host: NodeHost,
) -> Result<CompositionRuntime, String> {
    /// The booted node and the micros its cartridges contribute, as the shell loads them: each is
    /// a package whose component came out of the node's catalog, with the handles the node minted
    /// for it from its `uses` and the cartridge's grants.
    struct Hosted {
        node: clay_node::NodeComposition,
        cartridge_packages: Vec<clay_node::CartridgeMicro>,
        /// Cartridge micros that could not be loaded, for the shell's installation errors.
        cartridge_errors: Vec<String>,
    }
    static NODE: tokio::sync::OnceCell<Hosted> = tokio::sync::OnceCell::const_new();
    let hosted = NODE
        .get_or_try_init(|| async {
            let mut bootstrap = Vec::new();
            for directory in &host.pairing_directories {
                bootstrap.extend(
                    clay_node::read_tickets(&directory.join("bootstrap.txt"))
                        .map_err(|error| format!("cannot read the bootstrap tickets: {error:#}"))?,
                );
            }
            let mut node = clay_node::NodeComposition::boot(clay_node::NodeConfig {
                root: host.root.clone(),
                bootstrap,
                schemas: shell_schemas(),
                installs: Vec::new(),
                serve: host.serve,
            })
            .await
            .map_err(|error| format!("cannot boot the node: {error:#}"))?;
            let operator = node.operator();
            let grant_all = std::env::var("DAYTXT_GRANT_MICROS").is_ok_and(|value| value == "all");
            for files in &packages {
                install_bundled(&operator, files, grant_all).await?;
            }
            let mut cartridge_packages = Vec::new();
            let mut cartridge_errors = Vec::new();
            for loaded in node
                .sync_cartridge_micros()
                .await
                .map_err(|error| format!("cannot load the cartridges' micros: {error:#}"))?
            {
                match loaded {
                    Ok(micro) => cartridge_packages.push(micro),
                    Err(error) => cartridge_errors.push(format!("{error:#}")),
                }
            }
            let address = node.address();
            for directory in &host.pairing_directories {
                let path = directory.join("node-address.txt");
                std::fs::write(&path, &address)
                    .map_err(|error| format!("cannot write {}: {error}", path.display()))?;
            }
            Ok::<_, String>(Hosted {
                node,
                cartridge_packages,
                cartridge_errors,
            })
        })
        .await?;
    let mut package_errors = package_errors;
    package_errors.extend(hosted.cartridge_errors.iter().cloned());
    let node = &hosted.node;
    let mut browser_host = daytxt_core::browser::BrowserHost::new(
        Arc::new(|task| {
            tokio::spawn(task);
        }),
        Arc::new(|duration| Box::pin(tokio::time::sleep(duration))),
    );
    browser_host.invite_base_url = Some("daytxt-unstable://invite".to_owned());
    let navigation = daytxt_core::browser::Session::new(
        node.operator(),
        Arc::clone(&browser_host.spawn),
        Arc::clone(&browser_host.sleep),
    );
    let drawers = daytxt_core::browser::micro(node.operator(), browser_host);
    native_runtime(
        store,
        vec![drawers],
        packages,
        &hosted.cartridge_packages,
        package_errors,
        engine,
        &|micro| node.egress(micro),
    )
    .await
    .map(|mut runtime| {
        runtime.attach_navigation(navigation);
        runtime
    })
    .map_err(|error| format!("cannot load the store: {error}"))
}

/// A [`RuntimeLoader`] from an async constructor. Must be called inside a component, as a
/// `Callback` is owned by the current scope.
pub fn runtime_loader<Fut>(build: impl Fn() -> Fut + 'static) -> RuntimeLoader
where
    Fut: Future<Output = Result<CompositionRuntime, String>> + 'static,
{
    Callback::new(
        move |()| -> Pin<Box<dyn Future<Output = Result<CompositionRuntime, String>>>> {
            Box::pin(build())
        },
    )
}

/// The Android system back gesture, as the activity reports it. With `targetSdk` 36 the
/// platform's predictive back never delivers `KEYCODE_BACK` to the native activity: the system
/// either invokes an `OnBackInvokedCallback` the activity registered or, with none, closes the
/// app. `MainActivity` registers one and asks [`SystemBack::request`] from the UI thread
/// whether the shell will take the gesture; when it will not (the shell is on its home), the
/// activity moves the task to the background, which is what the system would have done.
pub struct SystemBack {
    requested: tokio::sync::Notify,
    can_back: std::sync::atomic::AtomicBool,
}

impl SystemBack {
    /// Claim the gesture for the shell if it has somewhere to go back to; whether it did.
    pub fn request(&self) -> bool {
        let claimed = self.can_back.load(std::sync::atomic::Ordering::Acquire);
        if claimed {
            self.requested.notify_one();
        }
        claimed
    }
}

/// The one system back of the process, read by the shell's `HostInputs` and driven by the
/// activity (see [`SystemBack`]).
pub static SYSTEM_BACK: SystemBack = SystemBack {
    requested: tokio::sync::Notify::const_new(),
    can_back: std::sync::atomic::AtomicBool::new(false),
};

/// Reads the system chrome currently covering the window, in logical px, given the window's
/// scale factor. Only a shell whose window has such chrome (Android) supplies one.
#[cfg(any(feature = "blitz", feature = "wry"))]
pub type InsetsSource = Callback<f64, Insets>;

/// What a shell mounts once the runtime exists: it reads the renderer's window events into
/// `HostInputs` and renders `Application`. Desktop picks per renderer (Wry or Blitz); Android
/// mounts [`BlitzApplication`].
pub type ReadyView = Callback<Signal<Option<CompositionRuntime>>, Element>;

/// The launch screen shared by the native shells: loads the runtime once, shows a failure
/// instead of a shell when the store or packages cannot be loaded, and mounts `ready` when the
/// runtime exists.
#[component]
pub fn Shell(load: RuntimeLoader, ready: ReadyView) -> Element {
    let mut runtime = use_signal(|| None::<CompositionRuntime>);
    let mut failure = use_signal(|| None::<String>);
    let theme_mode = use_signal(|| ThemeMode::Dark);
    use_context_provider(|| theme_mode);
    use_future(move || async move {
        match load.call(()).await {
            Ok(built) => runtime.set(Some(built)),
            Err(error) => failure.set(Some(error)),
        }
    });
    rsx! {
        ThemeRoot {
            family: "material".to_string(),
            mode: theme_mode(),
            main {
                class: "bg-background font-sans text-foreground",
                if let Some(error) = failure() {
                    p { role: "alert", "daytxt cannot start: {error}" }
                } else if runtime.read().is_some() {
                    {ready.call(runtime)}
                } else {
                    p { "part": "shell-start", role: "status", "Opening daytxt…" }
                }
            }
        }
    }
}

/// Mounts the shell under Blitz once the runtime exists; `Application` takes the runtime as a
/// signal. `insets` is the system chrome source of a window that has some (Android).
#[cfg(feature = "blitz")]
#[component]
pub fn BlitzApplication(
    runtime: Signal<Option<CompositionRuntime>>,
    insets: Option<InsetsSource>,
) -> Element {
    let initial = runtime
        .read()
        .clone()
        .expect("BlitzApplication mounts only with a built runtime");
    let runtime = use_signal(|| initial);
    // Blitz has no shadow roots: micros' stylesheets go into the light DOM.
    use_context_provider(|| clay_mdk::host::LightDomStylesheets);
    let host = use_host_inputs(insets);
    rsx! { Application { runtime, host } }
}

/// What the window tells the shell: its logical size (the shell never measures the DOM, and
/// Blitz panics if it tries to from a handler), and the platform back gesture. Android's
/// `KEYCODE_BACK` arrives from winit as `BrowserBack`; a mouse's back button is the desktop
/// equivalent. Neither is a key Blitz delivers to a focused element, so they are taken from the
/// window event stream.
#[cfg(feature = "blitz")]
fn use_host_inputs(insets_source: Option<InsetsSource>) -> HostInputs {
    use dioxus_native::winit::event::ButtonSource;
    use dioxus_native::winit::event::ElementState;
    use dioxus_native::winit::event::MouseButton;
    use dioxus_native::winit::event::WindowEvent;
    use dioxus_native::winit::keyboard::Key;
    use dioxus_native::winit::keyboard::NamedKey;
    use dioxus_native::winit::window::Window;
    let window: Arc<dyn Window> = use_hook(consume_context);
    let logical_size = |window: &Arc<dyn Window>| {
        let size = window.surface_size();
        let scale = window.scale_factor();
        (size.width as f64 / scale, size.height as f64 / scale)
    };
    let initial = logical_size(&window);
    let mut width = use_signal(|| initial.0);
    let mut height = use_signal(|| initial.1);
    let mut platform_back = use_signal(|| 0_u64);
    let can_back = use_signal(|| false);
    // A window without an `InsetsSource` (desktop) has no system chrome over its surface. With
    // one, the insets are re-read whenever the surface changes: winit-android reports neither
    // `InsetsChanged` nor `ContentRectChanged` (both are `warn!("TODO")`), and a rotation, a
    // bar appearing or a cutout all change the surface's size.
    let read_insets = move |window: &Arc<dyn Window>| {
        insets_source.map_or_else(Insets::default, |source| source.call(window.scale_factor()))
    };
    let mut insets = use_signal({
        let window = window.clone();
        move || read_insets(&window)
    });
    use_system_back(platform_back, can_back);
    dioxus_native::use_window_event(move |event, _| match event {
        WindowEvent::SurfaceResized(_) | WindowEvent::ScaleFactorChanged { .. } => {
            let (w, h) = logical_size(&window);
            width.set(w);
            height.set(h);
            insets.set(read_insets(&window));
        }
        WindowEvent::KeyboardInput { event, .. }
            if event.state == ElementState::Pressed
                && !event.repeat
                && event.logical_key == Key::Named(NamedKey::BrowserBack) =>
        {
            platform_back += 1;
        }
        WindowEvent::PointerButton {
            button: ButtonSource::Mouse(MouseButton::Back),
            state: ElementState::Pressed,
            ..
        } => platform_back += 1,
        _ => {}
    });
    HostInputs {
        width: width.into(),
        height: height.into(),
        insets: insets.into(),
        platform_back,
        can_back,
        // Blitz has no keyboard focus (`tabindex` panics it) and no pointer capture.
        renderer: daytxt_core::Renderer::Blitz,
        // The development seed: see `HostInputs::start`.
        start: std::env::var("DAYTXT_SHELL_OPEN").ok(),
    }
}

/// Ties the shell to [`SYSTEM_BACK`] on Android: each gesture the activity hands over counts as a
/// platform back, and whether the shell has somewhere to go back to is published for the
/// activity to read on its UI thread. Elsewhere no activity asks, so this does nothing.
#[cfg(any(feature = "blitz", feature = "wry"))]
fn use_system_back(platform_back: Signal<u64>, can_back: Signal<bool>) {
    #[cfg(target_os = "android")]
    {
        let mut platform_back = platform_back;
        use_future(move || async move {
            loop {
                SYSTEM_BACK.requested.notified().await;
                platform_back += 1;
            }
        });
        use_effect(move || {
            SYSTEM_BACK
                .can_back
                .store(can_back(), std::sync::atomic::Ordering::Release);
        });
    }
    #[cfg(not(target_os = "android"))]
    let _ = (platform_back, can_back);
}

/// What a webview host knows better than its window: the webview's own size in CSS px and the
/// device's CSS px per physical px. tao's Android window answers a scale factor of 1.0 whatever
/// the display density, and its size includes the status bar, which the WebView sits below, so
/// the Android shell reads both from the activity itself. `None` takes the window's (desktop).
#[cfg(feature = "wry")]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Viewport {
    pub width: f64,
    pub height: f64,
    pub scale: f64,
}

#[cfg(feature = "wry")]
pub type ViewportSource = Callback<(), Viewport>;

/// Mounts the shell under Wry once the runtime exists, on desktop or in an Android webview.
/// `insets` is the system chrome source of a window that has some (Android); `viewport` replaces
/// a window size and scale factor that are wrong (Android, see [`Viewport`]).
#[cfg(feature = "wry")]
#[component]
pub fn WryApplication(
    runtime: Signal<Option<CompositionRuntime>>,
    insets: Option<InsetsSource>,
    viewport: Option<ViewportSource>,
) -> Element {
    let initial = runtime
        .read()
        .clone()
        .expect("WryApplication mounts only with a built runtime");
    let runtime = use_signal(|| initial);
    let host = use_wry_host_inputs(insets, viewport);
    rsx! { Application { runtime, host } }
}

/// What the window tells the shell under Wry: its logical size, read from tao's resize events
/// (the shell never measures the DOM), the system chrome over it, and the platform back. The
/// webview is a browser engine, so the shell's keyboard paths are on and a split drag survives
/// the pointer leaving the window. A desktop webview gets no platform back gesture (the shell's
/// own back button is the only way back); an Android one gets the activity's, through
/// [`SYSTEM_BACK`].
#[cfg(feature = "wry")]
fn use_wry_host_inputs(
    insets_source: Option<InsetsSource>,
    viewport_source: Option<ViewportSource>,
) -> HostInputs {
    use dioxus_desktop::WindowEvent;
    use dioxus_desktop::tao::event::Event;
    let window = dioxus_desktop::use_window();
    let viewport = move || {
        viewport_source.map_or_else(
            || {
                let window = &dioxus_desktop::window().window;
                let scale = window.scale_factor();
                let size = window.inner_size().to_logical::<f64>(scale);
                Viewport {
                    width: size.width,
                    height: size.height,
                    scale,
                }
            },
            |source| source.call(()),
        )
    };
    let scale = move || viewport().scale;
    let logical_size = move || {
        let Viewport { width, height, .. } = viewport();
        (width, height)
    };
    // Re-read whenever the window changes: a rotation, a bar appearing or a cutout all change
    // its size, and tao reports no inset change of its own.
    let read_insets =
        move || insets_source.map_or_else(Insets::default, |source| source.call(scale()));
    let initial = logical_size();
    let mut width = use_signal(|| initial.0);
    let mut height = use_signal(|| initial.1);
    let mut insets = use_signal(read_insets);
    let platform_back = use_signal(|| 0_u64);
    let can_back = use_signal(|| false);
    use_system_back(platform_back, can_back);
    dioxus_desktop::use_wry_event_handler(move |event, _| {
        let Event::WindowEvent {
            window_id,
            event: WindowEvent::Resized(_) | WindowEvent::ScaleFactorChanged { .. },
            ..
        } = event
        else {
            return;
        };
        if *window_id == window.window.id() {
            let (w, h) = logical_size();
            width.set(w);
            height.set(h);
            insets.set(read_insets());
        }
    });
    HostInputs {
        width: width.into(),
        height: height.into(),
        insets: insets.into(),
        platform_back,
        can_back,
        renderer: daytxt_core::Renderer::Browser,
        // The development seed: see `HostInputs::start`.
        start: std::env::var("DAYTXT_SHELL_OPEN").ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    fn fixture_sidecar() -> clay_mdk::Sidecar {
        clay_mdk::Sidecar::new("fixture", 1, clay_mdk::ManifestBuilder::new().build())
    }
    #[tokio::test]
    async fn system_back_is_claimed_only_while_the_shell_can_go_back() {
        let back = SystemBack {
            requested: tokio::sync::Notify::const_new(),
            can_back: std::sync::atomic::AtomicBool::new(false),
        };
        assert!(
            !back.request(),
            "the shell on its home leaves back to the system"
        );
        back.can_back.store(true, Ordering::Release);
        assert!(back.request());
        // The permit is stored, so a request made before the shell's task waits is not lost.
        back.requested.notified().await;
    }

    /// A package named in [`ENABLED_ON_ADMISSION`] is admitted enabled; any other discovered
    /// package is admitted disabled.
    #[tokio::test]
    async fn the_theme_lab_is_admitted_enabled_and_other_packages_are_not() {
        let package = |origin: &str, sidecar: &clay_mdk::Sidecar| PackageFiles {
            origin: origin.to_owned(),
            manifest_json: serde_json::to_vec(sidecar).unwrap(),
            component: Vec::new(),
        };
        let theme_lab = package("theme-lab", &micro_theme_lab_manifest::sidecar());
        // Diagnostics do not authenticate a package, even if a path looks like a catalog origin.
        let fixture = package(
            "cartridge did:example:publisher/fixture",
            &fixture_sidecar(),
        );
        let theme_lab_id = clay_mdk::MicroId::local(micro_theme_lab_manifest::ID);
        let fixture_id = clay_mdk::MicroId::local("fixture");
        let runtime = native_runtime(
            Arc::new(clay_store::MemoryStore::default()),
            Vec::new(),
            vec![theme_lab, fixture],
            &[],
            Vec::new(),
            wasmtime_engine(standalone_wasmtime()),
            &|_| panic!("a bundled package must not look up node credentials"),
        )
        .await
        .unwrap();
        assert!(
            runtime.installation_errors.is_empty(),
            "{:?}",
            runtime.installation_errors
        );
        assert!(runtime.is_enabled(&theme_lab_id));
        assert!(!runtime.is_enabled(&fixture_id));
    }

    /// A cartridge replaces a bundle by name, but not another publisher's cartridge. Each
    /// factory receives its own component and the node is asked for egress by its full id.
    #[tokio::test]
    async fn cartridge_packages_keep_their_publishers_for_node_access() {
        let manifest_json = serde_json::to_vec(&fixture_sidecar()).unwrap();
        let bundled = PackageFiles {
            origin: "fixture".to_owned(),
            manifest_json: manifest_json.clone(),
            component: vec![],
        };
        let id = "did:example:publisher/fixture";
        let other_id = "did:example:other/fixture";
        let cartridge = |id: &str, component: &[u8]| clay_node::CartridgeMicro {
            micro: id.to_owned(),
            manifest_json: manifest_json.clone(),
            component: component.to_vec(),
        };
        let egress_ids = std::cell::RefCell::new(Vec::new());
        let engine = wasmtime_engine(standalone_wasmtime());
        let runtime = native_runtime(
            Arc::new(clay_store::MemoryStore::default()),
            Vec::new(),
            vec![bundled],
            &[cartridge(id, b"first"), cartridge(other_id, b"second")],
            Vec::new(),
            move |resources,
                  micro: clay_mdk::MicroId,
                  manifest,
                  bindings,
                  egress,
                  bytes: Vec<u8>| {
                match micro.as_str() {
                    published if published == id => assert_eq!(bytes, b"first"),
                    published if published == other_id => assert_eq!(bytes, b"second"),
                    other => panic!("unexpected package {other}"),
                }
                engine(resources, micro, manifest, bindings, egress, bytes)
            },
            &|micro| {
                egress_ids.borrow_mut().push(micro.to_owned());
                None
            },
        )
        .await
        .unwrap();
        assert!(runtime.installation_errors.is_empty());
        let mut egress_ids = egress_ids.into_inner();
        egress_ids.sort();
        assert_eq!(
            egress_ids,
            [other_id, id],
            "each lookup uses the full node identity"
        );
        assert!(runtime.micros().iter().any(|micro| micro.as_str() == id));
        assert!(
            runtime
                .micros()
                .iter()
                .any(|micro| micro.as_str() == other_id)
        );
        assert!(
            !runtime
                .micros()
                .contains(&clay_mdk::MicroId::local("fixture"))
        );
    }

    /// The shell's query and both of its presentations, written together into one document on the
    /// node this host boots, come back accepted and unchanged, and each presentation leads to the
    /// query stored beside it.
    #[tokio::test]
    async fn the_node_stores_the_shells_query_and_presentations() {
        use big_cabinet_core::DatumKey;
        use big_cabinet_core::DatumTag;
        use big_cabinet_core::DocId;
        use big_cabinet_core::authority::Rights;
        use big_cabinet_core::datum::DatumMember;
        use big_cabinet_core::dmeta::Uuid7;
        use big_cabinet_core::doc::At;
        use big_cabinet_core::doc::CommandId;
        use big_cabinet_core::doc::CreateDoc;
        use big_cabinet_core::doc::DatumKinds;
        use big_cabinet_core::doc::DatumRead;
        use big_cabinet_core::doc::DocScope;
        use big_cabinet_core::doc::MintDocCapability;
        use big_cabinet_core::doc::ReadDatums;
        use big_cabinet_core::doc::WriteDatums;
        use big_cabinet_core::doc::WriteMode;
        use big_cabinet_core::drawer::service::CreateDrawer;
        use daytxt_views::Presentation;
        use daytxt_views::Query;

        let root = tempfile::tempdir().unwrap();
        let node = clay_node::NodeComposition::boot(clay_node::NodeConfig {
            root: root.path().to_owned(),
            bootstrap: Vec::new(),
            schemas: shell_schemas(),
            installs: Vec::new(),
            serve: false,
        })
        .await
        .unwrap();
        let operator = node.operator();
        let drawer = operator
            .call(CreateDrawer {
                capability: None,
                command: CommandId::try_from(format!("native-drawer-{}", Uuid7::new())).unwrap(),
                accepts: None,
            })
            .await
            .unwrap();
        let placement = format!("owned {}", DocId::new(drawer.drawer.node().0));
        let create_cap = operator
            .call(MintDocCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: DocScope {
                    create: [placement.clone()].into(),
                    ..DocScope::default()
                },
            })
            .await
            .unwrap();
        let doc_id = operator
            .call(CreateDoc {
                capability: create_cap.capability_id,
                command: CommandId::try_from(format!("native-doc-{}", Uuid7::new())).unwrap(),
                placement,
                datums: Default::default(),
            })
            .await
            .unwrap()
            .doc_id;

        let key = |text: &str| text.parse::<DatumKey>().unwrap();
        let stored: std::collections::BTreeMap<DatumKey, serde_json::Value> = [
            (key(Query::NOTES), serde_json::to_value(Query::notes())),
            (
                key(Presentation::LIST),
                serde_json::to_value(Presentation::list()),
            ),
            (
                key(Presentation::TILES),
                serde_json::to_value(Presentation::tiles()),
            ),
        ]
        .map(|(key, value)| (key, value.unwrap()))
        .into();
        let kinds = DatumKinds::Only(
            [Query::ID, Presentation::ID]
                .map(|id| DatumTag::new(id).unwrap())
                .into(),
        );
        let docs = operator
            .call(MintDocCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: DocScope {
                    read: [(doc_id.clone(), kinds.clone())].into(),
                    write: [(doc_id.clone(), kinds)].into(),
                    ..DocScope::default()
                },
            })
            .await
            .unwrap();
        operator
            .call(WriteDatums {
                capability: docs.capability_id,
                command: None,
                drawer: drawer.drawer,
                doc_id: doc_id.clone(),
                mode: WriteMode::AtCurrent,
                set: stored.clone(),
                remove: Default::default(),
            })
            .await
            .unwrap();
        let read = operator
            .call(ReadDatums {
                capability: docs.capability_id,
                doc_id: doc_id.clone(),
                at: At::Current,
                datums: Some(stored.keys().cloned().collect()),
                optimistic: false,
            })
            .await
            .unwrap();
        let accepted: std::collections::BTreeMap<_, _> = read
            .datums
            .into_iter()
            .map(|(key, read)| match read {
                DatumRead::Accepted { value, .. } => (key, value),
                other => panic!("{key} is not accepted: {other:?}"),
            })
            .collect();
        assert_eq!(accepted, stored);

        for at in [Presentation::LIST, Presentation::TILES] {
            let view: Presentation = serde_json::from_value(accepted[&key(at)].clone()).unwrap();
            let query = view.resolve(&doc_id).unwrap().query;
            assert_eq!(query.document().resolve(&doc_id), doc_id, "{at}");
            let query: Query = serde_json::from_value(accepted[query.key()].clone()).unwrap();
            query.lower(&drawer).unwrap();
        }
        node.stop().await.unwrap();
    }
}
