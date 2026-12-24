//! Web composition shell for daytxt (ADR 018 §7): native built-ins linked by this
//! shell plus every package in `packages/index.json`, written by `x/daytxt-web.ts` from
//! each component's statically-read manifest. A package's bytes are fetched only when an
//! instance activates, and their digest is verified against the index before the browser
//! engine (`wcmp`) ever sees them.
use clay_dioxus_kit::ThemeMode;
use clay_dioxus_kit::ThemeRoot;
use clay_mdk::host::factory;
use daytxt_core::CompositionRuntime;
use daytxt_core::HostInputs;
use daytxt_core::Insets;
use daytxt_core::InstalledMicro;
use daytxt_core::Renderer;
use dioxus::prelude::*;
use serde::Deserialize;
use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;
use wasm_bindgen_futures::JsFuture;

/// One entry of `packages/index.json`: where the component lives, the BLAKE3 digest the shell
/// must verify after fetching, and the package's sidecar JSON (identity, authority, manifest).
/// STAND-IN until `big_cartridges` delivers manifests.
#[derive(Clone, Deserialize)]
struct PackageIndexEntry {
    location: String,
    digest: String,
    sidecar: clay_mdk::Sidecar,
}

/// One entry of `services/index.json`: a bundled service cartridge's recipe and nodule component.
#[derive(Clone, Deserialize)]
struct ServiceIndexEntry {
    manifest: String,
    wasm: String,
}

async fn fetch_bytes(url: &str) -> Result<Vec<u8>, String> {
    let window = web_sys::window().expect("the shell runs in a window");
    let response = JsFuture::from(window.fetch_with_str(url))
        .await
        .map_err(|error| format!("fetching {url}: {error:?}"))?
        .dyn_into::<web_sys::Response>()
        .expect("fetch resolves to a Response");
    if !response.ok() {
        return Err(format!("fetching {url}: HTTP {}", response.status()));
    }
    let buffer = JsFuture::from(
        response
            .array_buffer()
            .map_err(|error| format!("reading {url}: {error:?}"))?,
    )
    .await
    .map_err(|error| format!("reading {url}: {error:?}"))?;
    Ok(js_sys::Uint8Array::new(&buffer).to_vec())
}

/// The page URL's query: the web build's counterpart of the desktop launcher's environment
/// variables, for development and agent-driven runs (`x/daytxt-gui.ts`). `?open=<spec>` is
/// `DAYTXT_SHELL_OPEN` (the shell's start stack) and `?enable=all` is `DAYTXT_ENABLE_MICROS=all`
/// (every indexed package admitted enabled, so nothing needs clicking on a fresh browser store).
fn page_query() -> web_sys::UrlSearchParams {
    let search = web_sys::window()
        .expect("the shell runs in a window")
        .location()
        .search()
        .expect("a location has a search");
    web_sys::UrlSearchParams::new_with_str(&search).expect("a location's search is a query string")
}

/// Fetch one indexed package. The fetched bytes must hash to the indexed digest: nothing reads
/// a package whose bytes are not the ones the index pins.
async fn verified_package(entry: PackageIndexEntry) -> Result<clay_mdk::package::Package, String> {
    let bytes = fetch_bytes(&entry.location).await?;
    let location = entry.location;
    let package = clay_mdk::package::Package::new(clay_mdk::LOCAL_NAMESPACE, entry.sidecar, bytes)?;
    if package.digest() != entry.digest {
        return Err(format!(
            "package at {location} hashes to {} but the index pins {}",
            package.digest(),
            entry.digest
        ));
    }
    Ok(package)
}

/// Fetch and compile one indexed package on the browser's `WebAssembly` engine through
/// the shared `clay_rt_wcmp` seam. A digest mismatch is this micro's activation failure,
/// reported in its status row while the rest of the shell keeps running.
async fn indexed_package(entry: PackageIndexEntry) -> Result<clay_rt_wcmp::WcmpPackage, String> {
    let package = verified_package(entry).await?;
    clay_rt_wcmp_web::load(package.bytes()).await
}

/// What a bundled package asks of a node, as its cartridge envelope declares it. Declaring grants
/// nothing: the operator consents in the Settings section `access` contributes.
struct Declared {
    permbinds: std::collections::BTreeMap<String, big_cartridges_core::Permbind>,
    uses: std::collections::BTreeMap<String, big_cartridges_core::RoutineUse>,
}

/// Makes a bundled package a cartridge of this device's node, with the node access its manifest
/// crate declares and nothing granted. Only a cartridge has an actor on the node, so this is
/// what lets a bundled micro call it at all; the catalog's copy then replaces the bundled one
/// (see `web_runtime`). A bundled package that declares no node access is no cartridge and is
/// left to the package index.
///
/// The node keeps its installs, so a profile that already holds the same bundled package version
/// is left as it is and its package is not fetched again. A bumped version upgrades the install,
/// preserving its enablement and config document.
async fn install_bundled(
    operator: &clay_node::Operator,
    entry: &PackageIndexEntry,
) -> Result<(), String> {
    let Declared { permbinds, uses } = match entry.sidecar.id.as_str() {
        micro_lab_manifest::ID => {
            let declared = micro_lab_manifest::node_access();
            Declared {
                permbinds: declared.permbinds,
                uses: declared.uses,
            }
        }
        micro_intxt_manifest::ID => {
            let declared = micro_intxt_manifest::node_access();
            Declared {
                permbinds: declared.permbinds,
                uses: declared.uses,
            }
        }
        micro_slides_manifest::ID => {
            let declared = micro_slides_manifest::node_access();
            Declared {
                permbinds: declared.permbinds,
                uses: declared.uses,
            }
        }
        _ => return Ok(()),
    };
    let expected: big_cartridges_core::Version = format!("{}.0.0", entry.sidecar.package_version)
        .parse()
        .expect("a package version with two zeroes is a semver");
    let installed = operator
        .installed_version(&entry.sidecar.id)
        .await
        .map_err(|error| format!("{error:#}"))?;
    if installed.as_ref() == Some(&expected) {
        return Ok(());
    }
    let manifest = serde_json::to_vec(&entry.sidecar).expect("a sidecar is JSON");
    let package = verified_package(entry.clone()).await?;
    operator
        .install_package(&manifest, package.bytes().to_vec(), permbinds, uses)
        .await
        .map(drop)
        .map_err(|error| format!("{error:#}"))
}

/// Installs intxt's record schemas on the node as a record-only cartridge, so a fresh browser
/// node admits intxt's published records and patch blobs. The version and contents come from the
/// records themselves, exactly as native `day intxt install` computes them.
async fn install_intxt_records(operator: &clay_node::Operator) -> Result<(), String> {
    let schemas = intxt_core::cartridge::record_schemas();
    let version = schemas
        .version()
        .parse()
        .expect("a hex build makes a semver label");
    operator
        .install_records(
            "intxt",
            Some("org.example.intxt".to_owned()),
            version,
            schemas.lexicons,
            schemas.sidecars,
        )
        .await
        .map(drop)
        .map_err(|error| format!("{error:#}"))
}

/// Installs one bundled service cartridge on the node through its recipe and component. A service
/// already installed at the recipe's version is left as it is, so a reload does not fetch its
/// component again; a bumped version upgrades the install, preserving enablement and config.
/// Nothing is granted: the operator consents in the `access` Settings section.
async fn install_service(
    operator: &clay_node::Operator,
    entry: &ServiceIndexEntry,
) -> Result<(), String> {
    let manifest = fetch_bytes(&entry.manifest).await?;
    let recipe: serde_json::Value = serde_json::from_slice(&manifest)
        .map_err(|error| format!("{} is not a service recipe: {error}", entry.manifest))?;
    let name = recipe["name"]
        .as_str()
        .ok_or_else(|| format!("{} names no service", entry.manifest))?;
    let version: big_cartridges_core::Version = recipe["version"]
        .as_str()
        .ok_or_else(|| format!("{} names no service version", entry.manifest))?
        .parse()
        .map_err(|error| format!("{} has an invalid service version: {error}", entry.manifest))?;
    let installed = operator
        .installed_version(name)
        .await
        .map_err(|error| format!("{error:#}"))?;
    if installed.as_ref() == Some(&version) {
        return Ok(());
    }
    let component = fetch_bytes(&entry.wasm).await?;
    operator
        .install_service(&manifest, component)
        .await
        .map(drop)
        .map_err(|error| format!("{error:#}"))
}

/// The bundled service cartridges `services/index.json` lists. An index that cannot be fetched or
/// parsed is one installation error, and no service.
async fn service_index(errors: &mut Vec<String>) -> Vec<ServiceIndexEntry> {
    let bytes = match fetch_bytes("services/index.json").await {
        Ok(bytes) => bytes,
        Err(error) => {
            errors.push(error);
            return Vec::new();
        }
    };
    serde_json::from_slice(&bytes).unwrap_or_else(|error| {
        errors.push(format!("service index is not an index: {error}"));
        Vec::new()
    })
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

/// The bundled packages `packages/index.json` lists. An index that cannot be fetched or parsed
/// is one installation error in the lifecycle panel, and no package.
async fn package_index(errors: &mut Vec<String>) -> Vec<PackageIndexEntry> {
    let bytes = match fetch_bytes("packages/index.json").await {
        Ok(bytes) => bytes,
        Err(error) => {
            errors.push(error);
            return Vec::new();
        }
    };
    serde_json::from_slice(&bytes).unwrap_or_else(|error| {
        errors.push(format!("package index is not an index: {error}"));
        Vec::new()
    })
}

/// The page's side of the node worker (`node-worker.js`, which `x/daytxt-site.ts` assembles).
/// The worker boots the node, and the page hands it two `MessagePort`s at once: the operator's,
/// which this shell alone uses to load the cartridge catalog and to consent to grants, and the
/// guest origin's, which answers a micro's `dispatch.local` requests as a remote caller (ADR
/// 052). A micro's package is reached only through the egress the composition binds to it, so a
/// guest never holds the operator's port or a raw capability.
struct NodeWorker {
    /// Held for the page's life: dropping it would stop the worker and the node it holds.
    worker: web_sys::Worker,
    composition: clay_node::RemoteComposition,
}

thread_local! {
    static NODE: RefCell<Option<NodeWorker>> = const { RefCell::new(None) };
    static INITIAL_INVITE: RefCell<Option<String>> = const { RefCell::new(None) };
    static OPENED_FROM_INVITE: Cell<bool> = const { Cell::new(false) };
    static WEB_TIMERS: RefCell<BTreeMap<i32, Closure<dyn FnMut()>>> = const { RefCell::new(BTreeMap::new()) };
}

/// Captures an invite bearer token from `/invite-unstable#u…` on page load and immediately scrubs
/// the path and fragment from `location.href` and browser history via `history.replaceState`.
fn capture_and_scrub_initial_invite() {
    let Some(window) = web_sys::window() else {
        return;
    };
    let location = window.location();
    let pathname = location.pathname().unwrap_or_default();
    let hash = location.hash().unwrap_or_default();
    let is_invite_path = pathname == "/invite-unstable";
    let has_invite_fragment = hash.starts_with("#u") && hash.len() > 2;
    if !is_invite_path && !has_invite_fragment {
        return;
    }
    if has_invite_fragment {
        INITIAL_INVITE.with_borrow_mut(|slot| {
            *slot = Some(hash.trim_start_matches('#').to_owned());
        });
        OPENED_FROM_INVITE.set(true);
    }
    let search = location.search().unwrap_or_default();
    let clean = format!("/{search}");
    if let Ok(history) = window.history() {
        drop(history.replace_state_with_url(&wasm_bindgen::JsValue::NULL, "", Some(&clean)));
    }
}

fn invite_base_url() -> Option<String> {
    let origin = web_sys::window()?.location().origin().ok()?;
    Some(format!("{origin}/invite-unstable"))
}

/// Portable `Send + 'static` sleep over the browser's `setTimeout`, cancelling the timer cleanly
/// if the future is dropped early (for example when `invalidate()` wakes a feed).
fn web_sleep(duration: Duration) -> futures::future::BoxFuture<'static, ()> {
    struct SleepState {
        fired: bool,
        waker: Option<Waker>,
    }

    struct WebSleep {
        state: Arc<Mutex<SleepState>>,
        handle: Option<i32>,
    }

    impl Future for WebSleep {
        type Output = ();

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let mut state = self.state.lock().expect("sleep mutex poisoned");
            if state.fired {
                Poll::Ready(())
            } else {
                state.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }

    impl Drop for WebSleep {
        fn drop(&mut self) {
            let Some(handle) = self.handle.take() else {
                return;
            };
            let fired = self.state.lock().expect("sleep mutex poisoned").fired;
            if !fired {
                if let Some(window) = web_sys::window() {
                    window.clear_timeout_with_handle(handle);
                }
            }
            WEB_TIMERS.with_borrow_mut(|timers| {
                timers.remove(&handle);
            });
        }
    }

    let Some(window) = web_sys::window() else {
        return Box::pin(futures::future::ready(()));
    };
    let millis = i32::try_from(duration.as_millis()).unwrap_or(i32::MAX);
    let state = Arc::new(Mutex::new(SleepState {
        fired: false,
        waker: None,
    }));
    let callback_state = Arc::clone(&state);
    let callback = Closure::once(move || {
        let waker = {
            let mut guard = callback_state.lock().expect("sleep mutex poisoned");
            guard.fired = true;
            guard.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    });
    let Ok(handle) = window.set_timeout_with_callback_and_timeout_and_arguments_0(
        callback.as_ref().unchecked_ref(),
        millis,
    ) else {
        return Box::pin(futures::future::ready(()));
    };
    WEB_TIMERS.with_borrow_mut(|timers| {
        timers.insert(handle, callback);
    });
    Box::pin(WebSleep {
        state,
        handle: Some(handle),
    })
}

/// Best-effort clipboard write via `navigator.clipboard.writeText`, swallowing permission errors
/// cleanly so the UI never produces unhandled promise rejections.
fn copy_to_clipboard(text: &str) {
    let Some(window) = web_sys::window() else {
        return;
    };
    let Ok(navigator) =
        js_sys::Reflect::get(&window, &wasm_bindgen::JsValue::from_str("navigator"))
    else {
        return;
    };
    let Ok(clipboard) =
        js_sys::Reflect::get(&navigator, &wasm_bindgen::JsValue::from_str("clipboard"))
    else {
        return;
    };
    let Ok(write_fn) =
        js_sys::Reflect::get(&clipboard, &wasm_bindgen::JsValue::from_str("writeText"))
    else {
        return;
    };
    let Ok(write_fn) = write_fn.dyn_into::<js_sys::Function>() else {
        return;
    };
    if let Ok(result) = write_fn.call1(&clipboard, &wasm_bindgen::JsValue::from_str(text)) {
        if let Ok(promise) = result.dyn_into::<js_sys::Promise>() {
            wasm_bindgen_futures::spawn_local(async move {
                drop(JsFuture::from(promise).await);
            });
        }
    }
}

fn doc_capability(cartridge: &str) -> Option<big_cabinet_core::authority::CapId> {
    NODE.with_borrow(|slot| {
        slot.as_ref()
            .and_then(|node| node.composition.doc_capability(cartridge))
    })
}

/// Applies `changes` over `operator` and waits until the composition's handle follower has bound
/// the re-minted handles into the cartridge micro's egress, so a micro used right after consent
/// changes never sees retiring handles.
pub(crate) async fn set_cartridge_grants(
    operator: &clay_node::Operator,
    changes: Vec<big_cartridges_core::protocol::SetCartridgeGrant>,
) -> Result<(), String> {
    let Some(first) = changes.first() else {
        return Ok(());
    };
    let cartridge = first.cartridge_id.to_string();
    let mut handles = NODE.with_borrow(|slot| {
        slot.as_ref()
            .and_then(|node| node.composition.handles_changed(&cartridge))
    });
    // When granting everything on a micro that holds no document handle yet, putting the drawer
    // steward last lets all method grants write back-to-back: `doc_capability` becomes `Some`
    // only once the follower binds the final steward revision.
    let awaiting_docs = changes.len() > 1
        && doc_capability(&cartridge).is_none()
        && changes.iter().all(|c| c.cartridge_id == first.cartridge_id)
        && matches!(
            changes.last(),
            Some(last)
                if last.grant == big_cartridges_core::config::GrantKey::UnstableDrawerSteward
                    && last.value.is_some()
        );
    if awaiting_docs {
        if let Some(generation) = &mut handles {
            let _: u64 = *generation.borrow_and_update();
        }
        for change in changes {
            operator
                .call(change)
                .await
                .map_err(|error| error.to_string())?;
        }
        if let Some(generation) = &mut handles {
            while doc_capability(&cartridge).is_none() {
                if generation.changed().await.is_err() {
                    break;
                }
            }
        }
        return Ok(());
    }
    for change in changes {
        let cartridge = change.cartridge_id.to_string();
        let mut single = NODE.with_borrow(|slot| {
            slot.as_ref()
                .and_then(|node| node.composition.handles_changed(&cartridge))
        });
        let before = single
            .as_mut()
            .map(|generation| *generation.borrow_and_update());
        operator
            .call(change)
            .await
            .map_err(|error| error.to_string())?;
        if let (Some(generation), Some(before)) = (&mut single, before) {
            while *generation.borrow_and_update() <= before {
                if generation.changed().await.is_err() {
                    break;
                }
            }
        }
    }
    Ok(())
}

impl Drop for NodeWorker {
    /// Ending the worker ends the node it holds and releases the `big-node-web` Web Lock, so a
    /// later page on this origin can boot its own.
    fn drop(&mut self) {
        self.worker.terminate();
    }
}

/// Starts the node worker, transfers it a fresh operator port and guest port, and waits until it
/// answers that the node is booted and serving both.
async fn connect_node() -> Result<NodeWorker, String> {
    let options = web_sys::WorkerOptions::new();
    options.set_type(web_sys::WorkerType::Module);
    let worker = web_sys::Worker::new_with_options("./node-worker.js", &options)
        .map_err(|error| format!("starting the node worker: {error:?}"))?;
    let operator = web_sys::MessageChannel::new()
        .map_err(|error| format!("opening the operator port: {error:?}"))?;
    let guest = web_sys::MessageChannel::new()
        .map_err(|error| format!("opening the guest port: {error:?}"))?;
    let ports = js_sys::Object::new();
    let transferred = js_sys::Array::new();
    for (name, channel) in [("operatorPort", &operator), ("guestPort", &guest)] {
        let port = channel.port1();
        js_sys::Reflect::set(
            &ports,
            &wasm_bindgen::JsValue::from_str(name),
            port.as_ref(),
        )
        .map_err(|error| format!("naming the {name}: {error:?}"))?;
        transferred.push(&port);
    }
    worker
        .post_message_with_transfer(ports.as_ref(), transferred.as_ref())
        .map_err(|error| format!("handing the node worker its ports: {error:?}"))?;
    let operator = port_client(operator.port2());
    let guest = port_client(guest.port2());

    // The worker reports in JSON text: `{ ready: true }` once it serves both ports, or
    // `{ failed }` when the node could not boot.
    let (ready, answered) = futures::channel::oneshot::channel();
    let mut ready = Some(ready);
    let on_message =
        Closure::<dyn FnMut(web_sys::MessageEvent)>::new(move |event: web_sys::MessageEvent| {
            let message = event
                .data()
                .as_string()
                .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok());
            let Some(message) = message else {
                return;
            };
            // The answer is taken once; any later message finds nothing to send to.
            let Some(ready) = ready.take() else {
                return;
            };
            if message["ready"].as_bool() == Some(true) {
                drop(ready.send(Ok(())));
            } else if let Some(failed) = message["failed"].as_str() {
                drop(ready.send(Err(failed.to_owned())));
            }
        });
    worker.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
    let composition = clay_node::RemoteComposition::open(operator, guest);
    let booted = answered
        .await
        .map_err(|_| "the node worker stopped before it booted the node".to_owned());
    // The page reads nothing else from the worker: a micro's requests go through its egress.
    worker.set_onmessage(None);
    drop(on_message);
    booted??;
    Ok(NodeWorker {
        worker,
        composition,
    })
}

/// The page's end of a port to the node as a service transport. The driver that moves its
/// frames is polled for as long as the page lives.
fn port_client(port: web_sys::MessagePort) -> service_port_rs::MessagePortTransport {
    let (sink, stream) = service_port_rs::web::page_end(port);
    let (transport, driver) = service_port_rs::client(sink, stream);
    wasm_bindgen_futures::spawn_local(driver);
    transport
}

/// One micro a cartridge contributes, as the node's catalog publishes it: the package the shell
/// loads from the cartridge's manifest and component, whose `dispatch.local` egress is the
/// node's live handles for it. A name can only select which bundled package this one replaces;
/// it selects no actor and no capability.
fn catalog_micro(
    composition: &clay_node::RemoteComposition,
    cartridge: &clay_node::CartridgeMicro,
    enable_all: bool,
) -> Result<InstalledMicro, String> {
    let (namespace, _) = cartridge
        .micro
        .split_once('/')
        .expect("a cartridge id is <did>/<name>");
    let package = clay_mdk::package::Package::from_json(
        namespace,
        &cartridge.manifest_json,
        cartridge.component.clone(),
    )
    .map_err(|error| format!("cartridge {}: {error}", cartridge.micro))?;
    assert_eq!(
        package.id().as_str(),
        cartridge.micro,
        "the catalog builds the sidecar from the envelope"
    );
    let egress = composition.egress(&cartridge.micro);
    assert!(
        egress.is_some(),
        "a micro the catalog just synced holds an egress"
    );
    let sidecar = package.sidecar().clone();
    let bytes = package.bytes().to_vec();
    Ok(InstalledMicro {
        enabled_on_admission: enable_all,
        ..InstalledMicro::new(
            package.id().clone(),
            sidecar.clone(),
            move |id, resources, bindings| {
                clay_mdk::host::wcmp_factory(
                    resources,
                    id,
                    sidecar.manifest,
                    bindings,
                    egress.clone(),
                    move || {
                        let bytes = bytes.clone();
                        async move { clay_rt_wcmp_web::load(&bytes).await }
                    },
                )
            },
        )
    })
}

/// Every enabled micro the node's catalog publishes and the operator's consent panel over
/// them, with the node worker kept for the page's life. The bundled packages that declare node
/// access are installed on the node first, so the catalog publishes them. A node that cannot
/// boot, or a cartridge that cannot install or load, is one installation error in the lifecycle
/// panel; the bundled packages still run.
async fn node_catalog(
    errors: &mut Vec<String>,
    enable_all: bool,
    bundled: &[PackageIndexEntry],
) -> Vec<InstalledMicro> {
    let mut node = match connect_node().await {
        Ok(node) => node,
        Err(error) => {
            mark_node(false);
            errors.push(format!("node: {error}"));
            return Vec::new();
        }
    };
    let operator = node.composition.operator();
    if let Err(error) = install_intxt_records(&operator).await {
        errors.push(format!(
            "installing intxt's records on the node: {error}"
        ));
    }
    for entry in bundled {
        if let Err(error) = install_bundled(&operator, entry).await {
            errors.push(format!(
                "installing {} on the node: {error}",
                entry.sidecar.id
            ));
        }
    }
    for service in service_index(errors).await {
        if let Err(error) = install_service(&operator, &service).await {
            errors.push(format!("installing a bundled service on the node: {error}"));
        }
    }
    let loaded = match node.composition.sync_cartridge_micros().await {
        Ok(loaded) => loaded,
        Err(error) => {
            mark_node(false);
            errors.push(format!("node catalog: {error:#}"));
            Vec::new()
        }
    };
    let mut catalog: Vec<InstalledMicro> = loaded
        .into_iter()
        .map(|loaded| match loaded {
            Ok(cartridge) => catalog_micro(&node.composition, &cartridge, enable_all),
            Err(error) => Err(format!("cartridge micro: {error:#}")),
        })
        .filter_map(|micro| match micro {
            Ok(micro) => Some(micro),
            Err(error) => {
                errors.push(error);
                None
            }
        })
        .collect();
    let mut browser_host = daytxt_core::browser::BrowserHost::new(
        Arc::new(wasm_bindgen_futures::spawn_local),
        Arc::new(web_sleep),
    );
    browser_host.invite_base_url = invite_base_url();
    browser_host.initial_invite = INITIAL_INVITE.with_borrow_mut(Option::take);
    browser_host.copy_text = Some(Arc::new(copy_to_clipboard));
    catalog.push(daytxt_core::browser::micro(operator.clone(), browser_host));
    catalog.push(crate::access::micro(operator));
    NODE.with_borrow_mut(|slot| *slot = Some(node));
    mark_node(true);
    catalog
}

/// Records on the page's root whether the shell holds a booted node (`data-daytxt-node` is
/// `connected` or `failed`), for the shell's browser tests to read.
fn mark_node(connected: bool) {
    web_sys::window()
        .expect("the shell runs in a window")
        .document()
        .expect("a window has a document")
        .document_element()
        .expect("a document has a root element")
        .set_attribute(
            "data-daytxt-node",
            if connected { "connected" } else { "failed" },
        )
        .expect("the root element takes attributes");
}

/// Build the runtime once the package index arrives, over the browser's IndexedDB so manifest
/// rows persist across reloads. An index that cannot be fetched or parsed is one installation
/// error in the lifecycle panel; the native built-ins still run. A store that cannot open or
/// load (blocked or full browser storage) is an error the caller shows instead of a shell.
async fn web_runtime() -> Result<CompositionRuntime, String> {
    let store = clay_store::IndexedDbStore::open("daytxt")
        .await
        .map_err(|error| format!("cannot open browser storage: {error}"))?;
    let mut installed = native_micros();
    let enable_all = page_query()
        .get("enable")
        .is_some_and(|value| value == "all");
    let mut errors = Vec::new();
    let entries = package_index(&mut errors).await;
    let catalog = node_catalog(&mut errors, enable_all, &entries).await;
    // A bundled package the node's catalog publishes under the same name is the stand-in for
    // it (see `clay_mdk::LOCAL_NAMESPACE`): the catalog's copy is the one that runs, since only
    // it can use the node's credentials.
    let replaced: BTreeSet<String> = catalog
        .iter()
        .map(|micro| micro.sidecar.id.clone())
        .collect();
    for entry in entries {
        // Stand-in namespace until the node's DID installs packages (see
        // `clay_mdk::LOCAL_NAMESPACE`); a name that is not a plug name is this entry's
        // installation error.
        let id = match clay_mdk::MicroId::installed(clay_mdk::LOCAL_NAMESPACE, &entry.sidecar.id) {
            Ok(id) => id,
            Err(error) => {
                errors.push(format!("{}: {error}", entry.location));
                continue;
            }
        };
        if replaced.contains(&entry.sidecar.id) {
            continue;
        }
        let sidecar = entry.sidecar.clone();
        installed.push(InstalledMicro {
            enabled_on_admission: enable_all,
            ..InstalledMicro::new(id, sidecar.clone(), move |id, resources, bindings| {
                clay_mdk::host::wcmp_factory(
                    resources,
                    id,
                    sidecar.manifest,
                    bindings,
                    None,
                    move || indexed_package(entry.clone()),
                )
            })
        });
    }
    installed.extend(catalog);
    let mut runtime = CompositionRuntime::new(std::sync::Arc::new(store), installed)
        .await
        .map_err(|error| format!("cannot load browser storage: {error}"))?;
    runtime.installation_errors.extend(errors);
    micro_sample::seed_mock_defaults(runtime.documents());
    // Demo seed for the counter package `x/daytxt-web.ts` installs: start its config
    // at zero so the guest renders its value instead of the absent-config notice.
    runtime.documents().mock_documents().seed(
        clay_docs::FacetRoute {
            document: "counter-config".into(),
            branch: "main".into(),
            tag: micro_counter_manifest::CONFIG_TAG.into(),
            key_id: micro_counter_manifest::CONFIG_KEY.into(),
        },
        serde_json::json!(0),
    );
    Ok(runtime)
}

pub fn main() {
    console_error_panic_hook::set_once();
    capture_and_scrub_initial_invite();
    drop_events_of_removed_targets();
    dioxus::launch(App);
}

/// Keep one press from being answered twice.
///
/// Dioxus listens on every shadow root a micro is mounted in and on the page's root, and an event
/// that starts in a shadow root reaches each root around it too. The innermost listener answers it.
/// The page renders before the next one runs, and if that took the innermost root away, the next
/// no longer knows that the event was answered: it looks the pressed element up by an id that has
/// since been given to another, and presses that. Back on a phone then also picked the second tab
/// of the page under it.
///
/// So an event whose target is no longer in the page has been answered, and goes no further. The
/// check is on the element that hosts each shadow root, which an event passes after that root and
/// before the next one, whatever the order the listeners were added in. The interpreter should
/// remember the events it has answered; this goes when it does.
fn drop_events_of_removed_targets() {
    let stop_if_removed = Closure::<dyn Fn(web_sys::Event)>::new(|event: web_sys::Event| {
        let target = event.composed_path().get(0);
        if target
            .dyn_ref::<web_sys::Node>()
            .is_some_and(|node| !node.is_connected())
        {
            event.stop_propagation();
        }
    });
    // The window sees an event on its way in, before any root does. A host that already has the
    // check doesn't get it twice: adding the same function again does nothing.
    let guard_hosts = Closure::<dyn Fn(web_sys::Event)>::new(move |event: web_sys::Event| {
        for node in event.composed_path().iter() {
            if let Some(root) = node.dyn_ref::<web_sys::ShadowRoot>() {
                root.host()
                    .add_event_listener_with_callback(
                        &event.type_(),
                        stop_if_removed.as_ref().unchecked_ref(),
                    )
                    .expect("an element takes listeners");
            }
        }
    });
    let window = web_sys::window().expect("the shell runs in a window");
    for name in [
        "click",
        "dblclick",
        "contextmenu",
        "pointerdown",
        "pointerup",
        "pointercancel",
        "mousedown",
        "mouseup",
        "touchstart",
        "touchend",
        "keydown",
        "keyup",
        "input",
        "change",
        "submit",
        "focusin",
        "focusout",
    ] {
        window
            .add_event_listener_with_callback_and_bool(
                name,
                guard_hosts.as_ref().unchecked_ref(),
                true,
            )
            .expect("a window takes listeners");
    }
    // It listens for as long as the page is open.
    guard_hosts.forget();
}

#[component]
fn ReadyApp(runtime: Signal<Option<CompositionRuntime>>) -> Element {
    let initial = runtime
        .read()
        .clone()
        .expect("ReadyApp mounts only with a built runtime");
    let runtime = use_signal(|| initial);
    let host = use_host_inputs();
    // The signal `x/daytxt-gui.ts` waits on: the runtime is built and the shell is mounted.
    use_hook(|| {
        web_sys::window()
            .expect("the shell runs in a window")
            .document()
            .expect("a window has a document")
            .document_element()
            .expect("a document has a root element")
            .set_attribute("data-daytxt-ready", "")
            .expect("the root element takes attributes");
    });
    rsx! { daytxt_core::Application { runtime, host } }
}

fn inner_size() -> (f64, f64) {
    let window = web_sys::window().expect("the shell runs in a window");
    let dimension = |value: Result<wasm_bindgen::JsValue, wasm_bindgen::JsValue>| {
        value
            .expect("a window has a size")
            .as_f64()
            .expect("a window size is a number")
    };
    (
        dimension(window.inner_width()),
        dimension(window.inner_height()),
    )
}

/// What the page tells the shell: its size (the shell never measures the DOM), and the
/// browser's back button.
///
/// The browser has no event for "back was pressed" that can be cancelled, only `popstate` after
/// the history already moved. So while the shell has somewhere to go back to, the page keeps one
/// extra history entry in front of the user: back consumes it and the shell goes back instead of
/// the page leaving, and the entry is pushed again while the shell can still go back. The push
/// is decided from the shell's state as it was when the entry was consumed, so the last back to
/// home leaves one spare entry, and the press after that is a no-op before the next leaves the
/// page.
fn use_host_inputs() -> HostInputs {
    let initial = inner_size();
    let mut width = use_signal(|| initial.0);
    let mut height = use_signal(|| initial.1);
    let mut platform_back = use_signal(|| 0_u64);
    let can_back = use_signal(|| false);
    let mut guarded = use_signal(|| false);
    // A browser viewport has no system chrome over it.
    let insets = use_signal(Insets::default);
    let listeners = use_hook(|| {
        let window = web_sys::window().expect("the shell runs in a window");
        let on_resize = Closure::<dyn FnMut()>::new(move || {
            let (w, h) = inner_size();
            width.set(w);
            height.set(h);
        });
        let on_pop = Closure::<dyn FnMut()>::new(move || {
            guarded.set(false);
            platform_back += 1;
        });
        window
            .add_event_listener_with_callback("resize", on_resize.as_ref().unchecked_ref())
            .expect("a window takes listeners");
        window
            .add_event_listener_with_callback("popstate", on_pop.as_ref().unchecked_ref())
            .expect("a window takes listeners");
        Rc::new((on_resize, on_pop))
    });
    use_drop(move || {
        let window = web_sys::window().expect("the shell runs in a window");
        window
            .remove_event_listener_with_callback("resize", listeners.0.as_ref().unchecked_ref())
            .expect("a window takes listeners");
        window
            .remove_event_listener_with_callback("popstate", listeners.1.as_ref().unchecked_ref())
            .expect("a window takes listeners");
    });
    use_effect(move || {
        if can_back() && !guarded() {
            web_sys::window()
                .expect("the shell runs in a window")
                .history()
                .expect("a window has a history")
                .push_state(&wasm_bindgen::JsValue::NULL, "")
                .expect("the page may push its own history");
            guarded.set(true);
        }
    });
    HostInputs {
        width: width.into(),
        height: height.into(),
        insets: insets.into(),
        platform_back,
        can_back,
        renderer: Renderer::Browser,
        start: page_query().get("open").or_else(|| {
            OPENED_FROM_INVITE
                .get()
                .then(|| daytxt_core::browser::ID.to_owned())
        }),
    }
}

const THEME_STORAGE_KEY: &str = "daytxt.theme";

fn initial_theme_mode() -> ThemeMode {
    if let Some(query) = page_query().get("theme") {
        match query.as_str() {
            "light" => return ThemeMode::Light,
            "dark" => return ThemeMode::Dark,
            _ => {}
        }
    }
    let stored = web_sys::window()
        .and_then(|window| window.local_storage().ok().flatten())
        .and_then(|storage| storage.get_item(THEME_STORAGE_KEY).ok().flatten());
    match stored.as_deref() {
        Some("light") => ThemeMode::Light,
        Some("dark") => ThemeMode::Dark,
        // Nothing chosen here yet: follow the system.
        _ => {
            let dark = web_sys::window()
                .and_then(|window| {
                    window
                        .match_media("(prefers-color-scheme: dark)")
                        .ok()
                        .flatten()
                })
                .is_some_and(|query| query.matches());
            if dark {
                ThemeMode::Dark
            } else {
                ThemeMode::Light
            }
        }
    }
}

#[component]
fn App() -> Element {
    let mut runtime = use_signal(|| None::<CompositionRuntime>);
    let mut failure = use_signal(|| None::<String>);
    let theme_mode = use_signal(initial_theme_mode);
    use_context_provider(|| theme_mode);
    let mut settled = use_hook(|| CopyValue::new(*theme_mode.peek()));
    use_effect(move || {
        let mode = theme_mode();
        // Only a choice is stored. What the page opened with is not one, and storing it would stop
        // the page following the system.
        if *settled.peek() == mode {
            return;
        }
        settled.set(mode);
        if page_query().get("theme").is_none() {
            if let Some(storage) =
                web_sys::window().and_then(|window| window.local_storage().ok().flatten())
            {
                drop(storage.set_item(THEME_STORAGE_KEY, mode.class_name()));
            }
        }
    });
    use_future(move || async move {
        match web_runtime().await {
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
                    ReadyApp { runtime }
                } else {
                    p { "part": "shell-start", role: "status", "Opening daytxt…" }
                }
            }
        }
    }
}
