//! The operator's hand on a node, for a host's own surfaces: installing a package the host
//! bundles as a cartridge, and reading and changing what an installed cartridge is granted (ADR
//! 044 section 8, Clay on the node section 5).
//!
//! An [`Operator`] is the operator's XRPC port and nothing else: every call it makes is the
//! operator's, so a host keeps it on its own side and never hands it, or anything it answers, to a
//! guest. A guest reaches the node only through its [`crate::MicroEgress`], whose handles follow
//! the grants changed here.

use std::collections::BTreeMap;
use std::sync::Arc;

use big_blobs_core::BlobsScope;
use big_blobs_core::MintBlobsCapability;
use big_blobs_core::PutBlob;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::Nsid;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DatumPage;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DocsProtocol;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::PollDatums;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::DrawerInvites;
use big_cabinet_core::drawer::service::DrawerMembers;
use big_cabinet_core::drawer::service::DrawerViews;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::DrawersProtocol;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::ListInvites;
use big_cabinet_core::drawer::service::ListMembers;
use big_cabinet_core::reference::DatumKey;
use big_cabinet_core::reference::DatumPin;
use big_cabinet_core::reference::DatumReference;
use big_cabinet_core::reference::Location;
use big_cabinet_core::reference::ReferenceDocId;
use big_cartridges_core::CLAY_MICRO_MANIFEST_SCHEMA;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::Component;
use big_cartridges_core::Digest;
use big_cartridges_core::MicroContribution;
use big_cartridges_core::Permbind;
use big_cartridges_core::RoutineUse;
use big_cartridges_core::Version;
use big_cartridges_core::WasmComponent;
use big_cartridges_core::protocol::CartridgeGrantRecord;
use big_cartridges_core::protocol::CartridgesError;
use big_cartridges_core::protocol::GetCartridge;
use big_cartridges_core::protocol::GetPublisher;
use big_cartridges_core::protocol::InstallCartridge;
use big_cartridges_core::protocol::ListCartridgeGrants;
use big_cartridges_core::protocol::ListCartridgeInstalls;
use big_cartridges_core::protocol::PublishCartridgeVersion;
use big_cartridges_core::protocol::ResolveCartridgePin;
use big_cartridges_core::protocol::SetCartridgeEnabled;
use big_cartridges_core::protocol::StageCartridgeVersion;
use big_cartridges_core::registry::version_key;
use big_cartridges_core::registry::version_pin;
use futures::future::BoxFuture;
use method_core::ByteBody;
use method_core::Unary;
use serde::Deserialize;
use service_client_core_rs::Client;
use service_client_core_rs::transport::RemoteXrpc;
use service_client_core_rs::transport::Transport;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::Xrpc;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
use service_core_rs::Body;
use service_core_rs::ClientError;
use service_core_rs::Envelope;
use service_core_rs::RequestContext;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::ferr;

/// The component key a package's wasm is published under, as `big_cartridges`' importer names it.
const COMPONENT: &str = "component";
/// The component key a service cartridge's wasm is published under.
const SERVICE_COMPONENT: &str = "handler";

/// The staged component placeholder the registry replaces with the pin it writes.
fn staged_wasm(key: &str, digest: Digest, size: u64) -> Component {
    Component::Wasm(WasmComponent {
        // A provisional reference: the registry answers the stage with the pin it wrote the
        // component under, and that is what gets published.
        bytes: DatumPin::new(
            Location::new(
                DatumReference::new(
                    ReferenceDocId::SelfDoc,
                    DatumKey::new("staged", key.as_bytes().to_vec()).expect("a valid datum key"),
                ),
                None,
            )
            .expect("a location without a fragment is valid"),
        ),
        digest,
        size,
        media_type: "application/wasm".to_owned(),
        extra: Default::default(),
    })
}

/// The operator's port as the generic XRPC client takes it. That client, unlike the protocol
/// clients the catalog holds, carries a byte body, which uploading a component needs.
#[derive(Clone)]
struct Port(Arc<dyn RemoteXrpc>);

impl HttpTransport for Port {
    fn send(
        &self,
        request: XrpcRequest,
    ) -> impl Future<Output = Result<XrpcResponse, HttpTransportError>> {
        self.0.send(request)
    }
}

/// One installed cartridge that contributes a micro, as a consent surface shows it: what its envelope declares, and what
/// the operator has granted it so far. A permbind with no matching grant is declared only.
#[derive(Debug, Clone, PartialEq)]
pub struct CartridgeAccess {
    pub cartridge_id: CartridgeId,
    pub permbinds: BTreeMap<String, Permbind>,
    pub grants: Vec<CartridgeGrantRecord>,
}

/// The operator of the node a composition holds: [`crate::NodeComposition::operator`] or
/// [`crate::RemoteComposition::operator`]. Cheap to clone; every clone is the same port.
#[derive(Clone)]
pub struct Operator {
    /// The port as the generic XRPC client drives it: any method, and a future whose `Send` the
    /// compiler cannot see.
    calls: Client<Xrpc<Port>>,
    /// The same port as the typed docs client drives it. It answers a `Send` future, which is
    /// what a poll loop running beside the operator's own calls needs.
    docs: Client<Transport<DocsProtocol>>,
    /// The same port as the typed drawers client drives it, for host-side drawer/member/invite
    /// observation loops.
    drawers: Client<Transport<DrawersProtocol>>,
}

impl Operator {
    pub(crate) fn over(port: Arc<dyn RemoteXrpc>) -> Self {
        Self {
            calls: Client::new(Xrpc(Port(Arc::clone(&port)))),
            docs: Client::new(Transport::Remote(Arc::clone(&port))),
            drawers: Client::new(Transport::Remote(port)),
        }
    }

    /// One node method as the operator, with no handle to present: the port's own identity is
    /// what the node judges. This is how a host changes a grant (`SetCartridgeGrant`) or lists
    /// what the node holds for its consent surface.
    pub async fn call<M: Unary>(&self, request: M) -> Result<M::Output, ClientError<M::Error>> {
        self.calls.call(RequestContext::root(), request).await
    }

    /// One `pollDatums` over the same port as [`Operator::call], as a host that keeps a poll loop
    /// running needs it: the future is `Send` and outlives the operator, so it can be driven by a
    /// task the host spawns. The node judges the poll by the handle the request carries and by the
    /// caller's reach, exactly as it judges every other call over this port.
    ///
    /// This is the one node method a host's own loop reaches directly. Every other one it makes
    /// through `call`.
    pub fn poll_datums(
        &self,
        request: PollDatums,
    ) -> BoxFuture<'static, Result<DatumPage, ClientError<DocsError>>> {
        let docs = self.docs.clone();
        Box::pin(async move { docs.call(RequestContext::root(), request).await })
    }

    /// `listDrawers` over the operator's port as a `Send + 'static` future for host-side feeds.
    pub fn list_drawers(
        &self,
    ) -> BoxFuture<'static, Result<DrawerViews, ClientError<DrawersError>>> {
        let drawers = self.drawers.clone();
        Box::pin(async move {
            drawers
                .call(RequestContext::root(), ListDrawers { capability: None })
                .await
        })
    }

    /// `listMembers` over the operator's port as a `Send + 'static` future for host-side feeds.
    pub fn list_members(
        &self,
        drawer: DrawerRef,
    ) -> BoxFuture<'static, Result<DrawerMembers, ClientError<DrawersError>>> {
        let drawers = self.drawers.clone();
        Box::pin(async move {
            drawers
                .call(
                    RequestContext::root(),
                    ListMembers {
                        capability: None,
                        drawer,
                    },
                )
                .await
        })
    }

    /// `listInvites` over the operator's port as a `Send + 'static` future for host-side feeds.
    pub fn list_invites(
        &self,
        drawer: DrawerRef,
    ) -> BoxFuture<'static, Result<DrawerInvites, ClientError<DrawersError>>> {
        let drawers = self.drawers.clone();
        Box::pin(async move {
            drawers
                .call(
                    RequestContext::root(),
                    ListInvites {
                        capability: None,
                        drawer,
                    },
                )
                .await
        })
    }

    /// The version of the cartridge named `name` installed on this node, or `None` when it is
    /// not installed. A host compares the version of its bundled package or service recipe with
    /// this before fetching the component bytes on every start.
    pub async fn installed_version(&self, name: &str) -> Res<Option<Version>> {
        let (_, installed) = self.bundled_cartridge(name).await?;
        Ok(installed)
    }

    /// Installs a package the host bundles as a cartridge under the node's own publisher DID,
    /// with a new install's micro enabled, and answers its id. `manifest_json` is the package's
    /// sidecar (as `big_cartridges`' importer reads one: `id` is the cartridge name,
    /// `package_version` the semver major, `authority` the envelope's, and the rest the micro's
    /// description), and `permbinds` and `uses` are what the envelope declares and the micro
    /// takes. Nothing is granted: the cartridge reaches only what the operator grants it
    /// afterwards.
    ///
    /// A cartridge of that id already installed at the same version is left exactly as it is,
    /// version and enablement included, so calling this on every start is safe. A bumped
    /// `package_version` moves the install to the new version and keeps its enablement; the
    /// cartridge's config document (settings and grants) is preserved. A version label is
    /// immutable, so one that is already published is installed as published rather than
    /// republished: a host that changes its bundled package must change its package version.
    pub async fn install_package(
        &self,
        manifest_json: &[u8],
        component: Vec<u8>,
        permbinds: BTreeMap<String, Permbind>,
        uses: BTreeMap<String, RoutineUse>,
    ) -> Res<CartridgeId> {
        let serde_json::Value::Object(mut manifest) =
            serde_json::from_slice(manifest_json).wrap_err("the package manifest is not JSON")?
        else {
            return Err(ferr!("the package manifest is not a JSON object"));
        };
        let Some(serde_json::Value::String(name)) = manifest.remove("id") else {
            return Err(ferr!("the package manifest's `id` is not a string"));
        };
        let package_version = manifest
            .remove("package_version")
            .and_then(|value| value.as_u64())
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| ferr!("the package manifest's `package_version` is not a u32"))?;
        let authority = match manifest.remove("authority") {
            None => None,
            Some(serde_json::Value::String(authority)) => Some(authority),
            Some(_) => return Err(ferr!("the package manifest's `authority` is not a string")),
        };
        let version: Version = format!("{package_version}.0.0")
            .parse()
            .expect("an integer with two zeroes is a semver");
        let (id, installed) = self.bundled_cartridge(&name).await?;
        if installed
            .as_ref()
            .is_some_and(|installed| installed == &version)
        {
            return Ok(id);
        }
        let newly_installed = installed.is_none();
        let (digest, size) = self.upload_component(component).await?;
        let staged = self
            .call(StageCartridgeVersion {
                id: id.clone(),
                version: version.clone(),
                lexicons: BTreeMap::new(),
                sidecars: BTreeMap::new(),
                components: BTreeMap::from([(
                    COMPONENT.to_owned(),
                    staged_wasm(COMPONENT, digest, size),
                )]),
            })
            .await;
        match staged {
            Ok(mut envelope) => {
                envelope.authority = authority;
                envelope.permbinds = permbinds;
                envelope.micro = Some(MicroContribution {
                    component: COMPONENT.to_owned(),
                    schema: CLAY_MICRO_MANIFEST_SCHEMA.to_owned(),
                    description: manifest.into_iter().collect(),
                    uses,
                    extra: Default::default(),
                });
                envelope
                    .validate()
                    .wrap_err("the package does not make a valid cartridge")?;
                self.call(PublishCartridgeVersion { envelope })
                    .await
                    .wrap_err("publishing the package")?;
            }
            Err(ClientError::Method(CartridgesError::AlreadyPublished { .. })) => {}
            Err(error) => return Err(error).wrap_err("staging the package"),
        }
        self.install_published(
            &id,
            &version,
            big_cartridges_core::config::Component::Micro,
            newly_installed,
        )
        .await?;
        Ok(id)
    }

    /// Installs a service cartridge the host bundles under the node's own publisher DID, with a
    /// new install's nodule enabled, and answers its id.
    ///
    /// `recipe_json` is the recipe a service's build emits: `name`, `version`, `authority`,
    /// `lexicons`, `permbinds` and `nodule` (its `handler` artifact is recomputed from the
    /// uploaded component). Nothing is granted: the service reaches only what the operator grants
    /// it afterwards. A recipe of the same version already installed is left as it is (version and
    /// enablement included); a bumped version moves the install and keeps its enablement and
    /// config document, like [`Self::install_package`].
    pub async fn install_service(
        &self,
        recipe_json: &[u8],
        component: Vec<u8>,
    ) -> Res<CartridgeId> {
        #[derive(Deserialize)]
        struct Handler {
            digest: Digest,
            size: u64,
        }
        #[derive(Deserialize)]
        struct ServiceRecipe {
            handler: Handler,
            name: String,
            version: Version,
            #[serde(default)]
            authority: Option<String>,
            #[serde(default)]
            lexicons: BTreeMap<Nsid, serde_json::Value>,
            #[serde(default)]
            permbinds: BTreeMap<String, Permbind>,
            nodule: big_cartridges_core::Nodule,
        }
        let recipe: ServiceRecipe =
            serde_json::from_slice(recipe_json).wrap_err("the service recipe is not JSON")?;
        let (id, installed) = self.bundled_cartridge(&recipe.name).await?;
        if installed
            .as_ref()
            .is_some_and(|installed| installed == &recipe.version)
        {
            return Ok(id);
        }
        let newly_installed = installed.is_none();
        if recipe.handler.size != component.len() as u64
            || recipe.handler.digest != Digest::of(&component)
        {
            return Err(ferr!("the service handler does not match the recipe"));
        }
        let lexicons = recipe
            .lexicons
            .into_iter()
            .map(|(nsid, file)| {
                Ok((
                    nsid,
                    serde_json::from_value(file).wrap_err("a service Lexicon is not an object")?,
                ))
            })
            .collect::<Res<BTreeMap<_, _>>>()?;
        let (digest, size) = self.upload_component(component).await?;
        let staged = self
            .call(StageCartridgeVersion {
                id: id.clone(),
                version: recipe.version.clone(),
                lexicons,
                sidecars: BTreeMap::new(),
                components: BTreeMap::from([(
                    SERVICE_COMPONENT.to_owned(),
                    staged_wasm(SERVICE_COMPONENT, digest, size),
                )]),
            })
            .await;
        match staged {
            Ok(mut envelope) => {
                envelope.authority = recipe.authority;
                envelope.permbinds = recipe.permbinds;
                envelope.nodule = Some(recipe.nodule);
                envelope
                    .validate()
                    .wrap_err("the service does not make a valid cartridge")?;
                self.call(PublishCartridgeVersion { envelope })
                    .await
                    .wrap_err("publishing the service")?;
            }
            Err(ClientError::Method(CartridgesError::AlreadyPublished { .. })) => {}
            Err(error) => return Err(error).wrap_err("staging the service"),
        }
        self.install_published(
            &id,
            &recipe.version,
            big_cartridges_core::config::Component::Nodule,
            newly_installed,
        )
        .await?;
        Ok(id)
    }

    /// Installs a record-only cartridge the host bundles under the node's own publisher DID, with
    /// its record schemas admitted and its nodule component enabled, and answers its id.
    ///
    /// `lexicons` and `sidecars` are the JSON objects a service recipe carries. The same version
    /// already installed is left exactly as it is; another version moves the install and keeps
    /// its enablement and config document, like [`Self::install_package`].
    pub async fn install_records(
        &self,
        name: &str,
        authority: Option<String>,
        version: Version,
        lexicons: BTreeMap<Nsid, serde_json::Value>,
        sidecars: BTreeMap<Nsid, serde_json::Value>,
    ) -> Res<CartridgeId> {
        let (id, installed) = self.bundled_cartridge(name).await?;
        if installed
            .as_ref()
            .is_some_and(|installed| installed == &version)
        {
            return Ok(id);
        }
        let newly_installed = installed.is_none();
        let object = |value: serde_json::Value| {
            serde_json::from_value(value).wrap_err("a record schema is not an object")
        };
        let lexicons = lexicons
            .into_iter()
            .map(|(nsid, file)| Ok((nsid, object(file)?)))
            .collect::<Res<BTreeMap<_, _>>>()?;
        let sidecars = sidecars
            .into_iter()
            .map(|(nsid, document)| Ok((nsid, object(document)?)))
            .collect::<Res<BTreeMap<_, _>>>()?;
        let staged = self
            .call(StageCartridgeVersion {
                id: id.clone(),
                version: version.clone(),
                lexicons,
                sidecars,
                components: BTreeMap::new(),
            })
            .await;
        match staged {
            Ok(mut envelope) => {
                envelope.authority = authority;
                envelope.name = Some(name.to_owned());
                envelope.nodule = Some(big_cartridges_core::Nodule::default());
                envelope
                    .validate()
                    .wrap_err("the record cartridge is not valid")?;
                self.call(PublishCartridgeVersion { envelope })
                    .await
                    .wrap_err("publishing the record cartridge")?;
            }
            Err(ClientError::Method(CartridgesError::AlreadyPublished { .. })) => {}
            Err(error) => return Err(error).wrap_err("staging the record cartridge"),
        }
        self.install_published(
            &id,
            &version,
            big_cartridges_core::config::Component::Nodule,
            newly_installed,
        )
        .await?;
        Ok(id)
    }

    /// The node's publisher id for `name` and the version of its install, when installed.
    async fn bundled_cartridge(&self, name: &str) -> Res<(CartridgeId, Option<Version>)> {
        let publisher = self
            .call(GetPublisher {})
            .await
            .wrap_err("reading the node's publisher")?
            .publisher;
        let id = CartridgeId::new(&publisher, name)
            .wrap_err("the bundled cartridge's name is not a cartridge name")?;
        let installs = self
            .call(ListCartridgeInstalls {})
            .await
            .wrap_err("listing the node's installs")?
            .installs;
        let installed = match installs.iter().find(|record| record.cartridge_id == id) {
            Some(record) => {
                let resolved = self
                    .call(ResolveCartridgePin {
                        pin: record.install.cartridge.clone(),
                    })
                    .await
                    .wrap_err("resolving the installed cartridge's version")?;
                Some(resolved.cartridge.version)
            }
            None => None,
        };
        Ok((id, installed))
    }

    /// Uploads one component into the blob store and returns the digest and length the registry
    /// stages it under.
    async fn upload_component(&self, component: Vec<u8>) -> Res<(Digest, u64)> {
        let put = self
            .call(MintBlobsCapability {
                capability: None,
                scope: BlobsScope {
                    put: true,
                    ..BlobsScope::default()
                },
                rights: Rights::USE,
                subject: None,
            })
            .await
            .wrap_err("minting the component's upload handle")?
            .capability_id;
        let uploaded = self
            .calls
            .call_with_metadata(
                Envelope::new(RequestContext::root(), PutBlob { capability: put })
                    .with_body(Body::Bytes(ByteBody::from_bytes(component))),
            )
            .await
            .wrap_err("uploading the component")?
            .output;
        Ok((
            Digest(uploaded.blob_id.to_bytes32()),
            uploaded.length_octets,
        ))
    }

    /// Pins the published version at the registry document's heads, installs it, and enables
    /// `component` when this is a new install. The version must already be published (or
    /// staged/published by the caller). An upgrade keeps the component's stored enablement.
    async fn install_published(
        &self,
        id: &CartridgeId,
        version: &Version,
        component: big_cartridges_core::config::Component,
        newly_installed: bool,
    ) -> Res<()> {
        let doc_id = self
            .call(GetCartridge { id: id.clone() })
            .await
            .wrap_err("reading the published cartridge")?
            .doc_id;
        let key = version_key(version);
        let reader = self
            .call(MintDocCapability {
                capability: None,
                scope: DocScope {
                    read: [(doc_id.clone(), DatumKinds::Only([key.tag().clone()].into()))].into(),
                    ..DocScope::default()
                },
                rights: Rights::USE,
                subject: None,
            })
            .await
            .wrap_err("minting a read of the registry document")?
            .capability_id;
        // An install pins the version at the registry document's heads (ADR 044 section 2).
        let heads = self
            .call(ReadDatums {
                capability: reader,
                doc_id: doc_id.clone(),
                datums: Some([key].into()),
                at: At::Current,
                optimistic: false,
            })
            .await
            .wrap_err("reading the published version's heads")?
            .heads;
        self.call(InstallCartridge {
            cartridge: version_pin(doc_id, version, heads),
        })
        .await
        .wrap_err("installing the package")?;
        if newly_installed {
            self.call(SetCartridgeEnabled {
                cartridge_id: id.clone(),
                component,
                enabled: true,
            })
            .await
            .wrap_err("enabling the installed component")?;
        }
        Ok(())
    }

    /// Every installed cartridge that contributes a micro or a nodule service, with what it
    /// declares and what it is granted, for the host's consent surface. The node's own core
    /// cartridge is the node's fixed infrastructure and is not shown; other nodule-only services
    /// (such as the forge reader) stay visible for their `#net` and other grants.
    pub async fn access(&self) -> Res<Vec<CartridgeAccess>> {
        let installs = self
            .call(ListCartridgeInstalls {})
            .await
            .wrap_err("listing the node's installs")?
            .installs;
        let mut grants = self
            .call(ListCartridgeGrants { cartridge_id: None })
            .await
            .wrap_err("listing cartridge grants")?
            .grants;
        let mut access = Vec::with_capacity(installs.len());
        for record in installs {
            let resolved = self
                .call(ResolveCartridgePin {
                    pin: record.install.cartridge,
                })
                .await
                .wrap_err("resolving an install's pin")?;
            let cartridge = &resolved.cartridge;
            if cartridge.micro().is_none()
                && !(cartridge.nodule().is_some() && cartridge.id.name != "core")
            {
                continue;
            }
            let (own, others) = grants
                .into_iter()
                .partition(|grant| grant.cartridge_id == record.cartridge_id);
            grants = others;
            access.push(CartridgeAccess {
                cartridge_id: record.cartridge_id,
                permbinds: resolved.cartridge.permbinds,
                grants: own,
            });
        }
        Ok(access)
    }
}
