//! Native intxt authoring: the node's operator installs intxt's records, creates an intxt and finds
//! the intxts the node holds, over the node's own XRPC surface.

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::Bundle;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::PutDoc;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::AddedDoc;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::Standing;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::Nodule;
use big_cartridges_core::Version;
use big_cartridges_core::config::Component;
use big_cartridges_core::protocol::CartridgesError;
use big_cartridges_core::protocol::GetCartridge;
use big_cartridges_core::protocol::GetPublisher;
use big_cartridges_core::protocol::InstallCartridge;
use big_cartridges_core::protocol::ListCartridgeInstalls;
use big_cartridges_core::protocol::PublishCartridgeVersion;
use big_cartridges_core::protocol::SetCartridgeEnabled;
use big_cartridges_core::protocol::StageCartridgeVersion;
use big_cartridges_core::registry::version_key;
use big_cartridges_core::registry::version_pin;
use intxt_core::UNIVERSE;
use intxt_core::client::Caller;
use intxt_core::client::Index;
use intxt_core::client::IntxtError;
use intxt_core::generic::Body;
use intxt_core::generic::Intxt;
use intxt_core::generic::Title;
use service_client_core_rs::Client;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::Xrpc;
use service_core_rs::ClientError;
use service_core_rs::RequestContext;

/// The version intxt's records are published under. A version label is immutable in the registry,
/// so a change to the records needs a new one.
const VERSION: &str = "0.1.0";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cartridge registry: {0}")]
    Registry(#[from] ClientError<CartridgesError>),
    #[error("drawers: {0}")]
    Drawers(#[from] ClientError<DrawersError>),
    /// The node may have made the drawer or the index document: the reply was lost. Repeating the
    /// request would make another one, because Cabinet does not replay allocations yet.
    #[error("allocation outcome unknown; do not retry: {0}")]
    AllocationUnknown(#[source] ClientError<DrawersError>),
    #[error("documents: {0}")]
    Docs(#[from] ClientError<DocsError>),
    #[error("new document is not owned and listed")]
    NotListed,
    /// Cabinet would refuse the index's records, after the drawer and document were made.
    #[error("intxt's records are not installed and enabled on this node")]
    NotInstalled,
}

impl Error {
    fn allocation(error: ClientError<DrawersError>) -> Self {
        match error {
            ClientError::Transport {
                outcome_unknown: true,
                ..
            } => Self::AllocationUnknown(error),
            _ => Self::Drawers(error),
        }
    }
}

/// The node's operator acting natively. `transport` carries the operator's own identity; nothing
/// here holds a standing capability, each call mints the narrow handle it presents.
pub struct Native<H>(H);

impl<H: HttpTransport + Clone> Native<H> {
    pub fn new(transport: H) -> Self {
        Self(transport)
    }

    fn client(&self) -> Client<Xrpc<H>> {
        Client::new(Xrpc(self.0.clone()))
    }

    /// Publishes intxt's records as a record-only cartridge under the node's own publisher, installs
    /// it and enables it. Cabinet refuses a write of a record whose schema no enabled cartridge
    /// brings (`UnknownSchema`), so this comes before the first [`Self::create`].
    ///
    /// Safe to repeat: an installed cartridge is not republished, and enabling is idempotent.
    pub async fn install(&self) -> Result<CartridgeId, Error> {
        let client = self.client();
        let root = RequestContext::root;
        let (id, enabled) = self.records().await?;
        if enabled.is_none() {
            let version: Version = VERSION.parse().expect("a semver label");
            let bundle = Bundle::new(&UNIVERSE, Vec::new());
            let lexicons = bundle
                .lexicons()
                .expect("intxt's records are lexicon-aligned")
                .into_iter()
                .map(|lexicon| {
                    let nsid = lexicon.id.parse().expect("a record id is an NSID");
                    let file =
                        serde_json::from_value(lexicon.file).expect("a Lexicon is an object");
                    (nsid, file)
                })
                .collect();
            // Only Body declares a storage form: its order is a collaborative list.
            let body = bundle.document("Body").expect("Body is declared");
            let sidecars = [(
                Body::ID.parse().expect("a record id is an NSID"),
                serde_json::from_value(body.into()).expect("a schema is an object"),
            )]
            .into();
            let staged = client
                .call(
                    root(),
                    StageCartridgeVersion {
                        id: id.clone(),
                        version: version.clone(),
                        lexicons,
                        sidecars,
                        components: Default::default(),
                    },
                )
                .await;
            match staged {
                Ok(mut envelope) => {
                    envelope.authority = Some("org.example.intxt".into());
                    envelope.name = Some("intxt".into());
                    envelope.nodule = Some(Nodule::default());
                    client
                        .call(root(), PublishCartridgeVersion { envelope })
                        .await?;
                }
                // An earlier install published and then failed before installing.
                Err(ClientError::Method(CartridgesError::AlreadyPublished { .. })) => {}
                Err(error) => return Err(error.into()),
            }
            let doc_id = client
                .call(root(), GetCartridge { id: id.clone() })
                .await?
                .doc_id;
            let key = version_key(&version);
            let reader = client
                .call(
                    root(),
                    MintDocCapability {
                        capability: None,
                        rights: Rights::USE,
                        subject: None,
                        scope: DocScope {
                            read: [(doc_id.clone(), DatumKinds::Only([key.tag().clone()].into()))]
                                .into(),
                            ..DocScope::default()
                        },
                    },
                )
                .await?;
            // An install pins the version at the registry document's heads.
            let heads = client
                .call(
                    root(),
                    ReadDatums {
                        capability: reader.capability_id,
                        doc_id: doc_id.clone(),
                        datums: Some([key].into()),
                        at: At::Current,
                        optimistic: false,
                    },
                )
                .await?
                .heads;
            client
                .call(
                    root(),
                    InstallCartridge {
                        cartridge: version_pin(doc_id, &version, heads),
                    },
                )
                .await?;
        }
        if enabled == Some(true) {
            return Ok(id);
        }
        client
            .call(
                root(),
                SetCartridgeEnabled {
                    cartridge_id: id.clone(),
                    component: Component::Nodule,
                    enabled: true,
                },
            )
            .await?;
        Ok(id)
    }

    /// The id intxt's cartridge has on this node, and whether its records are installed (`Some`) and
    /// enabled.
    async fn records(&self) -> Result<(CartridgeId, Option<bool>), Error> {
        let client = self.client();
        let publisher = client
            .call(RequestContext::root(), GetPublisher {})
            .await?
            .publisher;
        let id = CartridgeId::new(&publisher, "intxt").expect("`intxt` is a cartridge name");
        let installs = client
            .call(RequestContext::root(), ListCartridgeInstalls {})
            .await?
            .installs;
        let enabled = installs
            .iter()
            .find(|record| record.cartridge_id == id)
            .map(|record| {
                record
                    .install
                    .nodule
                    .as_ref()
                    .is_some_and(|nodule| nodule.enabled)
            });
        Ok((id, enabled))
    }

    /// One attempt at a new intxt: a root drawer, an index document the drawer owns, and the index's
    /// marker, title and empty body in one write named `command`.
    ///
    /// Never repeat it after [`Error::AllocationUnknown`]. Cabinet's `CreateDrawer` and `PutDoc` do
    /// not replay under an idempotency key yet, so a repeat makes a second drawer or document. What
    /// such an attempt leaves behind is a drawer with no marked index, which nothing reads as an
    /// intxt ([`Self::list`] leaves it out).
    ///
    /// Refuses with [`Error::NotInstalled`] before making anything when the records are missing.
    pub async fn create(
        &self,
        title: Title,
        command: CommandId,
    ) -> Result<(DrawerRef, DocId), Error> {
        if self.records().await?.1 != Some(true) {
            return Err(Error::NotInstalled);
        }
        let client = self.client();
        let drawer = client
            .call(
                RequestContext::root(),
                CreateDrawer {
                    capability: None,
                    accepts: None,
                },
            )
            .await
            .map_err(Error::allocation)?;
        let added = self.put(&drawer, None).await?;
        if !added.listed || added.kind != EntryKind::Owned {
            return Err(Error::NotListed);
        }
        let set = [
            (Intxt::ID, serde_json::to_value(Intxt::default()).unwrap()),
            (Title::ID, serde_json::to_value(title).unwrap()),
            (Body::ID, serde_json::to_value(Body::default()).unwrap()),
        ]
        .map(|(tag, value)| (DatumKey::from_text(tag, "main").unwrap(), value));
        let kinds = DatumKinds::Only(set.iter().map(|(key, _)| key.tag().clone()).collect());
        let handle = client
            .call(
                RequestContext::root(),
                MintDocCapability {
                    capability: None,
                    rights: Rights::USE,
                    subject: None,
                    scope: DocScope {
                        write: [(added.doc.clone(), kinds)].into(),
                        ..DocScope::default()
                    },
                },
            )
            .await?;
        client
            .call(
                RequestContext::root(),
                WriteDatums {
                    capability: handle.capability_id,
                    command: Some(command),
                    drawer: drawer.drawer,
                    doc_id: added.doc.clone(),
                    mode: WriteMode::AtCurrent,
                    set: set.into(),
                    remove: Default::default(),
                },
            )
            .await?;
        Ok((drawer, added.doc))
    }

    /// Puts a document into `drawer`: a new one the drawer owns for `None`, an existing one shared
    /// into it for `Some`.
    async fn put(&self, drawer: &DrawerRef, doc: Option<DocId>) -> Result<AddedDoc, Error> {
        let client = self.client();
        let handle = client
            .call(
                RequestContext::root(),
                MintHostCapability {
                    capability: None,
                    subject: None,
                    rights: Rights::USE,
                    scope: HostScope {
                        drawers: [(drawer.drawer, DrawerAccess::Write)].into(),
                        ..HostScope::default()
                    },
                },
            )
            .await?;
        client
            .call(
                RequestContext::root(),
                PutDoc {
                    capability: handle.capability_id,
                    request: AddDoc {
                        drawer: drawer.clone(),
                        doc,
                    },
                },
            )
            .await
            .map_err(Error::allocation)
    }

    /// The intxts among the drawers this node holds a realm in, in the node's drawer order, each
    /// with its index or why the index cannot be read. A drawer with no marked index is not an
    /// intxt and is left out, as is one the node has lapsed in, which it can no longer read.
    ///
    /// Reads through one handle that reaches intxt's three records in those drawers and nothing
    /// else.
    pub async fn list(
        &self,
    ) -> Result<Vec<(DrawerView, Result<(DocId, Index), IntxtError>)>, Error> {
        let client = self.client();
        let mut drawers = client
            .call(RequestContext::root(), ListDrawers { capability: None })
            .await?
            .drawers;
        drawers.retain(|view| !matches!(view.standing, Standing::Lapsed { .. }));
        let reach = DrawerReach {
            access: DrawerAccess::Read,
            read: DatumKinds::Only(
                [Intxt::ID, Title::ID, Body::ID]
                    .map(|id| DatumTag::new(id).expect("a record id is a datum tag"))
                    .into(),
            ),
            write: DatumKinds::Only(Default::default()),
        };
        let handle = client
            .call(
                RequestContext::root(),
                MintDocCapability {
                    capability: None,
                    rights: Rights::USE,
                    subject: None,
                    scope: DocScope {
                        // Docs names a drawer in a scope by its node key in a DocId slot.
                        drawers: drawers
                            .iter()
                            .map(|view| (DocId::new(view.drawer.drawer.node().0), reach.clone()))
                            .collect(),
                        ..DocScope::default()
                    },
                },
            )
            .await?;
        let reader = Caller::new(self.0.clone(), handle.capability_id);
        let mut intxts = Vec::new();
        for view in drawers {
            match reader.open(&view).await {
                Ok(None) => {}
                Ok(Some(index)) => intxts.push((view, Ok(index))),
                Err(error) => intxts.push((view, Err(error))),
            }
        }
        Ok(intxts)
    }
}

#[cfg(test)]
mod e2e;
