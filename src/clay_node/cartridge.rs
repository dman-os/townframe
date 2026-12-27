//! Micros that cartridges contribute (Clay on the node section 5, ADR 049 sections 3 and 6, ADR 052).
//!
//! A cartridge in the node's catalog may carry a micro beside its nodule: one envelope, one
//! install datum, each component enabled on its own. [`crate::NodeComposition::sync_cartridge_micros`]
//! and [`crate::RemoteComposition::sync_cartridge_micros`] reconcile the micros of every install
//! whose `micro` member is enabled through one portable [`CartridgeCatalog`]:
//!
//! 1. the cartridges service resolves the install's pin to the envelope and its payloads
//!    (`resolveCartridgePin`, the same read a nodule's install takes);
//! 2. the typed [`big_cartridges_core::MicroContribution`] names the component by key, so the wasm
//!    bytes are read out of the blob store by the digest the envelope pins, and its Clay manifest
//!    is the contribution's `description` plus the identity the envelope owns (`id`,
//!    `package_version`, `authority`), which is the sidecar a host loads a package from;
//! 3. the micro's handles are the node's: the `micros` nodule of the core cartridge opens the
//!    micro's actor and mints dispatch, docs, drawers and blobs handles from its `uses`
//!    intersected with the cartridge's grants, and `micros.handles` answers them. The host mints
//!    nothing. It injects the live domain handles, presents the dispatch handle and signs with the
//!    actor capability on the micro's egress, and the guest names only operations.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::RwLock;

use async_trait::async_trait;
use big_blobs_core::BlobId;
use big_blobs_core::BlobsError;
use big_blobs_core::BlobsProtocol;
use big_blobs_core::BlobsScope;
use big_blobs_core::MintBlobsCapability;
use big_blobs_core::ReadBlob;
use big_cabinet_core::DatumTag;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::drawer::DrawerId;
use big_cabinet_core::drawer::EntryAccess;
use big_cartridges_core::CLAY_MICRO_MANIFEST_SCHEMA;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::Component;
use big_cartridges_core::Permbind;
use big_cartridges_core::ResolvedCartridge;
use big_cartridges_core::config::GrantBody;
use big_cartridges_core::config::GrantKey;
use big_cartridges_core::protocol::AWAIT_MAX_HOLD_MS;
use big_cartridges_core::protocol::AwaitCartridgeGrantRequest;
use big_cartridges_core::protocol::AwaitCartridgeGrants;
use big_cartridges_core::protocol::CartridgeInstallRecord;
use big_cartridges_core::protocol::CartridgesError;
use big_cartridges_core::protocol::CartridgesProtocol;
use big_cartridges_core::protocol::ListCartridgeGrantRequests;
use big_cartridges_core::protocol::ListCartridgeInstalls;
use big_cartridges_core::protocol::RequestCartridgeGrant;
use big_cartridges_core::protocol::ResolveCartridgePin;
use big_cartridges_core::protocol::SetCartridgeGrant;
#[cfg(not(target_arch = "wasm32"))]
use big_dispatch_core::DispatchProtocol;
#[cfg(not(target_arch = "wasm32"))]
use big_dispatch_core::Invoke;
use big_nodule_core::NoduleAdmission as _;
use big_nodule_core::config::ResolvedGrants;
use big_nodule_core::protocol::NodulesError;
use big_nodule_core::protocol::NodulesProtocol;
use big_nodule_exec::authority::AuthorityHost;
use big_nodule_exec::authority::MissingAuthorityLookup;
use big_nodule_exec::authority::NetUse;
use big_nodule_exec::authority::RoutineUses;
use futures::StreamExt;
use method_core::ByteBody;
use method_core::Method;
use method_core::Unary;
use micros_nodule::AwaitHandles;
use micros_nodule::CartridgeHandles;
use micros_nodule::Handles;
use micros_nodule::MicroHandles;
use micros_nodule::Moved;
use serde_json::Value;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::RemoteXrpc;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcClientError;
use service_client_core_rs::xrpc::decode_response;
use service_client_core_rs::xrpc::encode_request;
use service_core_rs::HttpMetadata;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;
use service_utils_rs::Spawner;
use service_utils_rs::StopToken;
use tokio::sync::watch;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::ferr;

use crate::Installed;
use crate::MicroEgress;
use crate::MintedState;
use crate::egress::GuestTransport;
use crate::egress::MicroAuthority;

/// The largest micro component the loader reads. The whole component is held in memory while it
/// compiles, as a nodule's handler is (`big_nodule_wasm`), so a hostile or mistaken envelope is
/// bounded by the same 64 MiB.
const MAX_COMPONENT_OCTETS: u64 = 64 * 1024 * 1024;

/// One micro a cartridge contributes, as a host loads a package from it: `manifest_json` and
/// `component` are the sidecar JSON and the wasm bytes of a standalone package, and `micro` is the
/// id the host installs it as, which is the cartridge's id (Clay on the node section 5).
#[derive(Debug, Clone)]
pub struct CartridgeMicro {
    /// The cartridge id text, `<did>/<name>`: the key of `egress`.
    pub micro: String,
    pub manifest_json: Vec<u8>,
    pub component: Vec<u8>,
}

#[derive(Clone)]
pub(crate) enum MicrosTransport {
    #[cfg(not(target_arch = "wasm32"))]
    InProcess {
        dispatch: Client<DispatchProtocol>,
        metadata: HttpMetadata,
    },
    Remote(Arc<dyn RemoteXrpc>),
}

#[derive(Clone)]
pub(crate) struct OperatorControl {
    pub(crate) cartridges: Client<CartridgesProtocol>,
    pub(crate) nodules: Client<NodulesProtocol>,
    pub(crate) blobs: Client<BlobsProtocol>,
    pub(crate) metadata: HttpMetadata,
    pub(crate) micros: MicrosTransport,
    pub(crate) guests: GuestTransport,
    pub(crate) authority: Arc<CompositionAuthority>,
}

pub(crate) struct CompositionAuthority {
    nodules: Client<NodulesProtocol>,
    metadata: HttpMetadata,
    closed: watch::Sender<bool>,
    states: RwLock<BTreeMap<CartridgeId, Arc<MintedState>>>,
    pending_requests: RwLock<BTreeMap<(CartridgeId, String), String>>,
}

impl CompositionAuthority {
    pub(crate) fn new(nodules: Client<NodulesProtocol>, metadata: HttpMetadata) -> Self {
        Self {
            nodules,
            metadata,
            closed: watch::channel(false).0,
            states: RwLock::default(),
            pending_requests: RwLock::default(),
        }
    }

    fn close(&self) {
        self.closed.send_replace(true);
        self.states.write().expect("states lock").clear();
    }

    fn register_state(&self, cartridge_id: CartridgeId, state: Arc<MintedState>) {
        if *self.closed.borrow() {
            return;
        }
        self.states
            .write()
            .expect("states lock")
            .insert(cartridge_id, state);
    }

    fn unregister_state(&self, cartridge_id: &CartridgeId) {
        self.states
            .write()
            .expect("states lock")
            .remove(cartridge_id);
    }

    async fn refresh_pending(&self) {
        if *self.closed.borrow() {
            return;
        }
        let Ok(listed) = self
            .nodules
            .call_with(
                RequestContext::root(),
                self.metadata.clone(),
                ListCartridgeGrantRequests {},
            )
            .await
        else {
            return;
        };
        let mut map = BTreeMap::new();
        for entry in listed.requests {
            map.insert((entry.cartridge_id, entry.permbind), entry.id.to_string());
        }
        *self.pending_requests.write().expect("pending lock") = map;
    }
}

#[async_trait]
impl AuthorityHost for CompositionAuthority {
    fn pending_request(&self, cartridge_id: &CartridgeId, permbind: &str) -> Option<String> {
        self.pending_requests
            .read()
            .expect("pending lock")
            .get(&(cartridge_id.clone(), permbind.to_owned()))
            .cloned()
    }

    async fn drawer_created(
        &self,
        context: &RequestContext,
        cartridge_id: &CartridgeId,
        drawer: DrawerId,
    ) -> Result<bool, NodulesError> {
        if *self.closed.borrow() {
            return Ok(false);
        }
        let Some(state) = self
            .states
            .read()
            .expect("states lock")
            .get(cartridge_id)
            .cloned()
        else {
            return Ok(false);
        };
        let mut closed = self.closed.subscribe();
        let mut generation = state.generation.subscribe();
        let before = *generation.borrow_and_update();
        self.nodules
            .call_with(
                context.clone(),
                self.metadata.clone(),
                SetCartridgeGrant {
                    cartridge_id: cartridge_id.clone(),
                    grant: GrantKey::Drawer(drawer),
                    value: Some(GrantBody::access(EntryAccess::Admin)),
                },
            )
            .await
            .map_err(|error| match error {
                ClientError::Method(CartridgesError::Context(cx)) => NodulesError::Context(cx),
                ClientError::Method(CartridgesError::Denied) => NodulesError::Denied,
                ClientError::Method(CartridgesError::UnknownCartridge(id)) => {
                    NodulesError::UnknownCartridge(id)
                }
                other => NodulesError::Storage(other.to_string()),
            })?;
        while *generation.borrow_and_update() <= before {
            tokio::select! {
                changed = generation.changed() => {
                    if changed.is_err() {
                        return Ok(false);
                    }
                }
                changed = closed.changed() => {
                    if changed.is_err() || *closed.borrow() {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }
}

pub(crate) struct CartridgeCatalog {
    control: OperatorControl,
    follower: HandlesFollower,
}

impl CartridgeCatalog {
    pub(crate) fn start(control: OperatorControl) -> Self {
        let follower = HandlesFollower::start(control.clone());
        Self { control, follower }
    }

    pub(crate) async fn stop(self) {
        self.control.authority.close();
        self.follower.stop().await;
    }

    pub(crate) async fn sync(
        &mut self,
        installed: &mut BTreeMap<String, Installed>,
    ) -> Res<Vec<Res<CartridgeMicro>>> {
        self.control.authority.refresh_pending().await;
        let installs = self
            .control
            .nodules
            .call_with(
                RequestContext::root(),
                self.control.metadata.clone(),
                ListCartridgeInstalls {},
            )
            .await
            .wrap_err("listing the installed cartridges")?
            .installs;
        let wanted: Vec<CartridgeInstallRecord> = installs
            .into_iter()
            .filter(|record| {
                record
                    .install
                    .micro
                    .as_ref()
                    .is_some_and(|micro| micro.enabled)
            })
            .collect();
        let wanted_ids: BTreeSet<String> = wanted
            .iter()
            .map(|record| record.cartridge_id.to_string())
            .collect();
        let dropped: Vec<String> = installed
            .iter()
            .filter(|(micro, entry)| entry.revision.is_some() && !wanted_ids.contains(*micro))
            .map(|(micro, _)| micro.clone())
            .collect();
        for micro in dropped {
            installed
                .remove(&micro)
                .expect("the micro was listed from the table");
            if let Ok(parsed) = micro.parse::<CartridgeId>() {
                self.control.authority.unregister_state(&parsed);
            }
            self.follower.unwatch(&micro);
        }
        let mut loaded = Vec::with_capacity(wanted.len());
        for record in wanted {
            let micro = record.cartridge_id.to_string();
            loaded.push(
                self.sync_one(installed, record)
                    .await
                    .wrap_err_with(|| format!("loading the micro of cartridge {micro}")),
            );
        }
        Ok(loaded)
    }

    async fn sync_one(
        &mut self,
        installed_map: &mut BTreeMap<String, Installed>,
        record: CartridgeInstallRecord,
    ) -> Res<CartridgeMicro> {
        let control = self.control.clone();
        let CartridgeInstallRecord {
            cartridge_id,
            install,
        } = record;
        let resolved = control
            .cartridges
            .call_with(
                RequestContext::root(),
                control.metadata.clone(),
                ResolveCartridgePin {
                    pin: install.cartridge.clone(),
                },
            )
            .await
            .map_err(pin_error)?;
        if resolved.cartridge.id != cartridge_id {
            return Err(ferr!(
                "the install is of `{cartridge_id}` but its pin names the envelope of `{}`",
                resolved.cartridge.id
            ));
        }
        let cartridge = &resolved.cartridge;
        let contribution = cartridge
            .micro()
            .expect("an install has a micro member exactly when its envelope contributes one");
        if contribution.schema != CLAY_MICRO_MANIFEST_SCHEMA {
            return Err(ferr!(
                "the micro's manifest is `{}`, and this host loads only `{CLAY_MICRO_MANIFEST_SCHEMA}`",
                contribution.schema
            ));
        }
        let component = resolved
            .components
            .get(&contribution.component)
            .expect("the registry resolves every component the envelope names");
        let Component::Wasm(wasm) = component else {
            return Err(ferr!("the micro's component is not a wasm component"));
        };
        let Some(component) =
            read_component_blob(&control, BlobId::new(wasm.digest.0), MAX_COMPONENT_OCTETS).await?
        else {
            return Err(ferr!(
                "the micro's component is not in this node's blob store yet; the next sync retries"
            ));
        };
        assert_eq!(
            blake3::hash(&component).as_bytes(),
            &wasm.digest.0,
            "the blob store returned bytes that do not hash to their id"
        );
        let manifest_json = sidecar_json(cartridge, contribution)?;

        let micro = cartridge_id.to_string();
        let revision = cartridge.revision();
        let installed = match installed_map.remove(&micro) {
            Some(held) if held.revision == Some(revision) => held,
            held => {
                let answer = handles(&control, &cartridge_id).await?;
                let handles = only_micro(&answer.micros, &cartridge_id);
                let (egress, state) = match held {
                    Some(Installed { egress, state, .. }) => (egress, state),
                    None => (
                        Arc::new(MicroEgress::detached(control.guests.clone())),
                        Arc::new(MintedState::new(None)),
                    ),
                };
                control
                    .authority
                    .register_state(cartridge_id.clone(), Arc::clone(&state));
                let lookup = MissingAuthorityLookup::new(
                    cartridge_id.clone(),
                    Arc::clone(&control.authority) as Arc<dyn AuthorityHost>,
                );
                let (authority, routines) = build_micro_authority(
                    &control,
                    &cartridge_id,
                    &resolved,
                    Some(handles.handles.dispatch),
                    &lookup,
                )
                .await?;
                let watched = Watched {
                    cartridge_id: cartridge_id.clone(),
                    resolved,
                    lookup,
                    revision: answer.revision.clone(),
                    egress: Arc::clone(&egress),
                    state: Arc::clone(&state),
                };
                self.follower
                    .watch(micro.clone(), watched, handles, authority, routines);
                Installed {
                    egress,
                    #[cfg(not(target_arch = "wasm32"))]
                    config: None,
                    state,
                    revision: Some(revision),
                }
            }
        };
        installed_map.insert(micro.clone(), installed);
        Ok(CartridgeMicro {
            micro,
            manifest_json,
            component,
        })
    }
}

async fn collect_blob_stream(mut stream: ByteBody, max_octets: u64) -> Res<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.wrap_err("streaming the micro's component blob")?;
        if (out.len() as u64) + (chunk.len() as u64) > max_octets {
            return Err(ferr!(
                "the micro's component exceeds the {max_octets}-octet limit"
            ));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

async fn read_component_blob(
    control: &OperatorControl,
    blob_id: BlobId,
    max_octets: u64,
) -> Res<Option<Vec<u8>>> {
    let capability = control
        .blobs
        .call_with(
            RequestContext::root(),
            control.metadata.clone(),
            MintBlobsCapability {
                capability: None,
                scope: BlobsScope {
                    read: BTreeSet::from([blob_id]),
                    ..BlobsScope::default()
                },
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .wrap_err("minting a component blob read capability")?
        .capability_id;
    let params = ReadBlob {
        capability,
        blob_id,
    };
    let stream = match &control.micros {
        #[cfg(not(target_arch = "wasm32"))]
        MicrosTransport::InProcess { .. } => match control
            .blobs
            .call_with(RequestContext::root(), control.metadata.clone(), params)
            .await
        {
            Ok(stream) => stream,
            Err(ClientError::Method(BlobsError::NotFound)) => return Ok(None),
            Err(error) => return Err(ferr!("reading the micro's component blob: {error}")),
        },
        MicrosTransport::Remote(remote) => {
            let cx = RequestContext::root();
            let encoded = encode_request(ReadBlob::XRPC, &cx, &control.metadata, &params)
                .map_err(|error| ferr!("encoding {}: {error}", ReadBlob::XRPC.nsid))?;
            let response = remote
                .send(encoded)
                .await
                .map_err(|error| ferr!("reading the micro's component blob: {error}"))?;
            if !response.status.is_success() {
                match decode_response::<Value, BlobsError>(
                    ReadBlob::XRPC,
                    cx.request_id,
                    response.status,
                    &response.headers,
                    &response.body,
                ) {
                    Err(XrpcClientError::Domain {
                        error: BlobsError::NotFound,
                        ..
                    }) => return Ok(None),
                    Err(error) => return Err(ferr!("reading the micro's component blob: {error}")),
                    Ok(_) => unreachable!("non-2xx status cannot decode as success"),
                }
            }
            match response.body {
                XrpcBody::Bytes(stream) => stream,
                XrpcBody::Json(bytes) => ByteBody::from_bytes(bytes),
            }
        }
    };
    collect_blob_stream(stream, max_octets).await.map(Some)
}

async fn build_micro_authority(
    control: &OperatorControl,
    cartridge_id: &CartridgeId,
    resolved: &ResolvedCartridge,
    dispatch_cap: Option<CapId>,
    lookup: &MissingAuthorityLookup,
) -> Res<(MicroAuthority, HashMap<CapId, RoutineUses>)> {
    let uses = &resolved
        .cartridge
        .micro()
        .expect("cartridge contributes a micro")
        .uses;
    let listed = match control
        .nodules
        .call_with(
            RequestContext::root(),
            control.metadata.clone(),
            AwaitCartridgeGrants {
                cartridge_id: cartridge_id.clone(),
                since: None,
                hold_ms: 0,
            },
        )
        .await
    {
        Ok(listed) => listed,
        Err(ClientError::Method(CartridgesError::UnknownCartridge(_))) => {
            return Ok((MicroAuthority::default(), HashMap::new()));
        }
        Err(error) => return Err(error).wrap_err("reading cartridge grants"),
    };
    let granted = ResolvedGrants::from_grants(listed.grants.iter().map(|r| (&r.grant, &r.value)))
        .map_err(|reason| ferr!("resolving cartridge grants: {reason}"))?;
    let (effective, _) = resolved.bind_operations(&granted.operations);

    let mut routine_uses = RoutineUses::default();
    let mut covered_operations = BTreeSet::new();
    if !uses.is_empty() {
        covered_operations.insert(RequestCartridgeGrant::XRPC.nsid.to_owned());
        covered_operations.insert(AwaitCartridgeGrantRequest::XRPC.nsid.to_owned());
    }
    let settings_kinds = resolved.settings_kinds();
    let mut settings_read = false;
    let mut settings_write = false;
    let mut datum_read = false;
    let mut datum_write = false;
    let mut drawers_read = false;
    let mut drawers_write = false;
    let mut first_drawers_binding = None;
    let mut first_doc_drawers_binding = None;
    let mut first_steward_binding = None;

    for (binding, usage) in uses {
        let permbind = resolved
            .cartridge
            .permbinds
            .get(binding)
            .expect("admission refuses a micro use without its permbind");
        match permbind {
            Permbind::Method(method) => {
                covered_operations.insert(method.nsid.to_string());
                if !effective.operations.contains(method.nsid.as_str()) {
                    routine_uses
                        .ungranted
                        .insert(method.nsid.to_string(), binding.clone());
                }
            }
            Permbind::Datum(datum) => {
                datum_read |= usage.read;
                datum_write |= usage.write || usage.create || usage.delete;
                if let Ok(tag) = DatumTag::new(datum.nsid.to_string())
                    && settings_kinds.covers(&DatumKinds::Only(std::iter::once(tag).collect()))
                {
                    settings_read |= usage.read;
                    settings_write |= usage.write || usage.create || usage.delete;
                }
            }
            Permbind::Drawers(drawer) => {
                let read = usage.read && drawer.read.is_some();
                let write = (usage.write && drawer.write.is_some())
                    || (usage.delete && drawer.delete.is_some());
                let create = usage.create && drawer.create.is_some();
                drawers_read |= read || write;
                drawers_write |= write;
                if (read || write || create) && first_drawers_binding.is_none() {
                    first_drawers_binding = Some(binding.clone());
                }
                if (read || write) && first_doc_drawers_binding.is_none() {
                    first_doc_drawers_binding = Some(binding.clone());
                }
            }
            Permbind::UnstableDrawerSteward(_) => {
                if first_steward_binding.is_none() {
                    first_steward_binding = Some(binding.clone());
                }
            }
            Permbind::Net(net) => {
                if let Ok(target) = net.target() {
                    routine_uses.nets.push(NetUse {
                        binding: binding.clone(),
                        permbind: net.clone(),
                        granted: granted.nets.iter().any(|grant| grant.covers(&target)),
                        target,
                    });
                }
            }
            Permbind::Unknown(_) => {}
        }
    }

    if settings_read || (drawers_read && datum_read) {
        covered_operations.insert(ReadDatums::XRPC.nsid.to_owned());
    }
    if settings_write || (drawers_write && datum_write) {
        covered_operations.insert(WriteDatums::XRPC.nsid.to_owned());
    }

    let routines = match dispatch_cap {
        Some(cap) => HashMap::from([(cap, routine_uses)]),
        None => HashMap::new(),
    };

    let drawers_permbind = first_drawers_binding.or_else(|| first_steward_binding.clone());
    let docs_permbind = if (drawers_read && datum_read) || (drawers_write && datum_write) {
        first_doc_drawers_binding.or(first_steward_binding)
    } else {
        first_steward_binding
    };

    let host_for_refresh = Arc::clone(&control.authority);
    let refresh_requests: Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync> =
        Arc::new(move || {
            let host = Arc::clone(&host_for_refresh);
            Box::pin(async move {
                host.refresh_pending().await;
            })
        });

    Ok((
        MicroAuthority {
            cartridge_id: Some(cartridge_id.clone()),
            host: Some(Arc::clone(&control.authority) as Arc<dyn AuthorityHost>),
            lookup: Some(lookup.clone()),
            covered_operations,
            drawers_permbind,
            docs_permbind,
            refresh_requests: Some(refresh_requests),
        },
        routines,
    ))
}

/// The one micro a cartridge contributes. The envelope carries one unnamed micro (ADR 050
/// section 1's several micros per cartridge are not built), and the nodule answers a micro for
/// every enabled cartridge that ships one, which `sync_one` has just checked this one does.
fn only_micro<'a>(micros: &'a [MicroHandles], cartridge: &CartridgeId) -> &'a MicroHandles {
    let mut micros = micros.iter();
    let micro = micros
        .next()
        .unwrap_or_else(|| panic!("the micros nodule answered no micro for `{cartridge}`"));
    assert!(
        micros.next().is_none(),
        "the micros nodule answered several micros for `{cartridge}`, which ships one"
    );
    micro
}

/// A micro the host has mounted, as the follower binds new handles to it.
#[derive(Clone)]
struct Watched {
    cartridge_id: CartridgeId,
    resolved: ResolvedCartridge,
    lookup: MissingAuthorityLookup,
    /// The handles revision the egress was last bound at, as `micros.handles` names it.
    revision: String,
    egress: Arc<MicroEgress>,
    state: Arc<MintedState>,
}

impl Watched {
    /// Updates `MissingAuthorityLookup`, replaces the egress binding, records `doc_capability`,
    /// and finally bumps `state.generation` so waiters waking from `drawer_created` or
    /// `handles_changed` observe every updated surface consistently.
    fn bind(
        &self,
        micro: Option<&MicroHandles>,
        authority: MicroAuthority,
        routines: HashMap<CapId, RoutineUses>,
    ) {
        self.lookup.set(routines);
        self.egress.bind(micro, authority);
        *self
            .state
            .doc_capability
            .lock()
            .expect("doc capability lock") = micro.and_then(|micro| micro.handles.docs);
        self.state
            .generation
            .send_modify(|generation| *generation += 1);
    }
}

/// The composition's one follower of the `micros` nodule: a task that long-polls
/// `micros.awaitHandles` for every micro the host has mounted and binds what it answers (ADR 052
/// section 3). A host with several cartridges polls once.
pub(crate) struct HandlesFollower {
    watched: watch::Sender<BTreeMap<String, Watched>>,
    stop: StopToken,
}

impl HandlesFollower {
    /// Starts the task on the active runtime (`tokio` natively, `spawn_local` on `wasm32`).
    pub(crate) fn start(control: OperatorControl) -> Self {
        let (stop, spawner) = StopToken::new();
        let (watched, changes) = watch::channel(BTreeMap::new());
        spawner
            .spawn(follow_handles(
                control,
                spawner.clone(),
                watched.clone(),
                changes,
            ))
            .expect("a fresh spawner is open");
        Self { watched, stop }
    }

    /// Follows `watched` from now on, replacing an earlier one of the same micro.
    fn watch(
        &self,
        micro: String,
        watched: Watched,
        handles: &MicroHandles,
        authority: MicroAuthority,
        routines: HashMap<CapId, RoutineUses>,
    ) {
        self.watched.send_modify(|all| {
            watched.bind(Some(handles), authority, routines);
            all.insert(micro, watched);
        });
    }

    fn unwatch(&self, micro: &str) {
        self.watched.send_modify(|all| {
            all.remove(micro)
                .expect("an installed cartridge micro is watched")
                .bind(None, MicroAuthority::default(), HashMap::new());
        });
    }

    /// Cancels the task and waits for it. The composition stops it before the node, because it
    /// calls the node's services.
    pub(crate) async fn stop(self) {
        self.stop.stop().await;
    }
}

async fn follow_handles(
    control: OperatorControl,
    spawner: Spawner,
    watched: watch::Sender<BTreeMap<String, Watched>>,
    mut changes: watch::Receiver<BTreeMap<String, Watched>>,
) {
    const SENDER_LIVES: &str = "the follower's handle holds the sender until it stops the task";
    loop {
        let snapshot: BTreeMap<String, Watched> = changes.borrow_and_update().clone();
        let since: BTreeMap<String, String> = snapshot
            .iter()
            .map(|(micro, entry)| (micro.clone(), entry.revision.clone()))
            .collect();
        if since.is_empty() {
            tokio::select! {
                () = spawner.cancelled() => return,
                changed = changes.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
            continue;
        }
        let moved = tokio::select! {
            () = spawner.cancelled() => return,
            changed = changes.changed() => {
                if changed.is_err() {
                    return;
                }
                continue;
            }
            moved = await_handles(&control, since) => match moved {
                Ok(moved) => moved,
                Err(_) if spawner.is_cancelled() => return,
                Err(error) => panic!("following the handles of the cartridges' micros: {error:#}"),
            }
        };
        control.authority.refresh_pending().await;
        let mut authorities = BTreeMap::new();
        for (cartridge, handles) in &moved.cartridges {
            if let Some(entry) = snapshot.get(cartridge) {
                match build_micro_authority(
                    &control,
                    &entry.cartridge_id,
                    &entry.resolved,
                    handles.micros.first().map(|m| m.handles.dispatch),
                    &entry.lookup,
                )
                .await
                {
                    Ok(pair) => {
                        authorities.insert(cartridge.clone(), pair);
                    }
                    Err(_) if spawner.is_cancelled() => return,
                    Err(error) => {
                        panic!("resolving authority of micro `{cartridge}`: {error:#}");
                    }
                }
            }
        }
        watched.send_if_modified(|all| {
            if changes.has_changed().expect(SENDER_LIVES) {
                return false;
            }
            for (cartridge, handles) in moved.cartridges {
                let entry = all
                    .get_mut(&cartridge)
                    .expect("the response is for a polled cartridge");
                entry.revision = handles.revision;
                let (authority, routines) = authorities.remove(&cartridge).unwrap_or_default();
                entry.bind(handles.micros.first(), authority, routines);
            }
            true
        });
    }
}

/// Calls a method of the `micros` nodule as the node's operator (ADR 052 section 3).
async fn call_micros<M>(control: &OperatorControl, request: &M) -> Res<M::Output>
where
    M: Method + Unary,
{
    let nsid = M::XRPC.nsid;
    match &control.micros {
        #[cfg(not(target_arch = "wasm32"))]
        MicrosTransport::InProcess { dispatch, metadata } => {
            let output = dispatch
                .call_with(
                    RequestContext::root(),
                    metadata.clone(),
                    Invoke::json(
                        nsid,
                        serde_json::to_value(request).expect("a method's request is JSON"),
                        Default::default(),
                    ),
                )
                .await
                .wrap_err_with(|| format!("calling {nsid}"))?;
            Ok(serde_json::from_value(output.body.into_json())
                .expect("the micros nodule answers the shape it declares"))
        }
        MicrosTransport::Remote(remote) => {
            let cx = RequestContext::root();
            let encoded = encode_request(M::XRPC, &cx, &control.metadata, request)
                .map_err(|error| ferr!("encoding {nsid}: {error}"))?;
            let response = remote
                .send(encoded)
                .await
                .map_err(|error| ferr!("calling {nsid}: {error}"))?;
            let decoded = decode_response::<M::Output, micros_nodule::MicrosError>(
                M::XRPC,
                cx.request_id,
                response.status,
                &response.headers,
                &response.body,
            )
            .map_err(|error| ferr!("decoding {nsid}: {error}"))?;
            Ok(decoded.output)
        }
    }
}

async fn handles(control: &OperatorControl, cartridge: &CartridgeId) -> Res<CartridgeHandles> {
    call_micros(
        control,
        &Handles {
            cartridge_id: cartridge.to_string(),
            micro: None,
        },
    )
    .await
}

async fn await_handles(control: &OperatorControl, since: BTreeMap<String, String>) -> Res<Moved> {
    call_micros(
        control,
        &AwaitHandles {
            since,
            hold_ms: AWAIT_MAX_HOLD_MS,
        },
    )
    .await
}

fn pin_error(error: ClientError<CartridgesError>) -> utils_rs::prelude::eyre::Report {
    match error {
        ClientError::Method(
            error @ (CartridgesError::UnknownCartridge(_)
            | CartridgesError::UnknownVersion { .. }
            | CartridgesError::PinnedEnvelopeUnreadable { .. }
            | CartridgesError::PinnedDatumUnreadable { .. }),
        ) => {
            ferr!("the pinned version is not available yet, and the next sync retries it: {error}")
        }
        ClientError::Method(
            error @ (CartridgesError::Rejected(_)
            | CartridgesError::Signature(_)
            | CartridgesError::PinnedDatumInvalid { .. }
            | CartridgesError::PinnedDocumentMismatch { .. }
            | CartridgesError::PinnedRevisionMismatch { .. }),
        ) => ferr!("the registry refuses the pinned version: {error}"),
        error => ferr!("resolving the pinned version failed: {error}"),
    }
}

fn sidecar_json(
    cartridge: &big_cartridges_core::Cartridge,
    contribution: &big_cartridges_core::MicroContribution,
) -> Res<Vec<u8>> {
    let mut sidecar: serde_json::Map<String, Value> = contribution
        .description
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let package_version = u32::try_from(cartridge.version.0.major)
        .map_err(|_| ferr!("the version {} has no u32 major", cartridge.version))?;
    sidecar.insert("id".to_owned(), Value::String(cartridge.id.name.clone()));
    sidecar.insert("package_version".to_owned(), package_version.into());
    if let Some(authority) = &cartridge.authority {
        sidecar.insert("authority".to_owned(), Value::String(authority.clone()));
    }
    Ok(serde_json::to_vec(&Value::Object(sidecar)).expect("a JSON object serializes"))
}
