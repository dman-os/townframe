//! Native intxt authoring: the node's operator installs intxt's records, creates an intxt and finds
//! the intxts the node holds, over the node's own XRPC surface.

use std::collections::BTreeMap;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Universe;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::doc::WriteReceipt;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::ChangeLinks;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::LinkChange;
use big_cabinet_core::drawer::service::LinkMode;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::PutDoc;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::AddedDoc;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::Nodule;
use big_cartridges_core::config::Component;
use big_cartridges_core::protocol::CartridgesError;
use big_cartridges_core::protocol::GetCartridge;
use big_cartridges_core::protocol::GetPublisher;
use big_cartridges_core::protocol::InstallCartridge;
use big_cartridges_core::protocol::ListCartridgeInstalls;
use big_cartridges_core::protocol::ListCartridges;
use big_cartridges_core::protocol::PublishCartridgeVersion;
use big_cartridges_core::protocol::SetCartridgeEnabled;
use big_cartridges_core::protocol::StageCartridgeVersion;
use big_cartridges_core::registry::version_key;
use big_cartridges_core::registry::version_pin;
use intxt_core::UNIVERSE;
use intxt_core::client::Activity;
use intxt_core::client::Caller;
use intxt_core::client::Index;
use intxt_core::client::IntxtError;
use intxt_core::client::SessionHeader;
use intxt_core::client::TurnRecord;
use intxt_core::generic::Body;
use intxt_core::generic::Intxt;
use intxt_core::generic::Title;
use intxt_core::work::AgentSession;
use intxt_core::work::PromptTurn;
use intxt_core::work::Worktree;
use intxt_core::work::WorktreeOp;
use serde_json::Value;
use service_client_core_rs::Client;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::Xrpc;
use service_core_rs::ClientError;
use service_core_rs::RequestContext;

mod association;
pub use association::Association;
pub use association::Entry;
pub use association::Selection;

mod session;
pub use session::CommitExcerpt;
pub use session::MAX_EXCERPT_TEXT_OCTETS;
pub use session::SessionAssociation;
pub use session::SessionExcerpt;
pub use session::TurnExcerpt;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cartridge registry: {0}")]
    Registry(#[from] ClientError<CartridgesError>),
    #[error("drawers: {0}")]
    Drawers(#[from] ClientError<DrawersError>),
    /// The node may have made the drawer or the index document: the reply was lost. Cabinet replays
    /// an allocation under the same command, so repeating the operation with the command it was
    /// given is safe; repeating it with another command makes a second one.
    #[error("allocation outcome unknown; repeat it only with the same command: {0}")]
    AllocationUnknown(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("documents: {0}")]
    Docs(#[from] ClientError<DocsError>),
    #[error(transparent)]
    Intxt(#[from] IntxtError),
    #[error("projection is not listed as shared in the destination")]
    NotSupplied,
    #[error("the association changed or is no longer listed; select again")]
    AssociationChanged,
    #[error("invalid association: {0}")]
    Selection(String),
    /// Cabinet would refuse the index's records, after the drawer and document were made.
    #[error("intxt's records are not installed and enabled on this node")]
    NotInstalled,
}

impl Error {
    fn allocation<E>(error: ClientError<E>) -> Self
    where
        Self: From<ClientError<E>>,
        ClientError<E>: std::error::Error + Send + Sync + 'static,
    {
        match error {
            ClientError::Transport {
                outcome_unknown: true,
                ..
            } => Self::AllocationUnknown(Box::new(error)),
            _ => Self::from(error),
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

    /// Read private capture summaries without acquiring a write or transcript handle.
    pub async fn recent(&self, capture: DrawerId, limit: u32) -> Result<Vec<Activity>, Error> {
        Ok(self
            .capture_reader(capture, [Worktree::ID, WorktreeOp::ID, AgentSession::ID])
            .await?
            .recent(capture, limit)
            .await?)
    }

    /// List recorded session headers in private capture without reading turn text.
    pub async fn sessions(&self, capture: DrawerId) -> Result<Vec<SessionHeader>, Error> {
        Ok(self
            .capture_reader(capture, [AgentSession::ID])
            .await?
            .sessions(capture)
            .await?)
    }

    /// Read the turns of one named private session document.
    pub async fn turns(&self, capture: DrawerId, doc: &DocId) -> Result<Vec<TurnRecord>, Error> {
        Ok(self
            .capture_reader(capture, [PromptTurn::ID])
            .await?
            .turns(doc)
            .await?)
    }

    /// Read the one operation an exact private inventory selector names.
    pub async fn select_op(
        &self,
        capture: DrawerId,
        selector: &str,
    ) -> Result<(Worktree, WorktreeOp), Error> {
        Ok(self
            .capture_reader(capture, [Worktree::ID, WorktreeOp::ID])
            .await?
            .select_op(capture, selector)
            .await?)
    }

    /// Replay only the named worktree's committed private operation slots.
    pub async fn read_ops(
        &self,
        capture: DrawerId,
        doc: &DocId,
        worktree: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<WorktreeOp>, Error> {
        Ok(self
            .capture_reader(capture, [Worktree::ID, WorktreeOp::ID])
            .await?
            .read_ops(doc, worktree, range)
            .await?)
    }

    async fn capture_reader<const N: usize>(
        &self,
        capture: DrawerId,
        tags: [&str; N],
    ) -> Result<Caller<H>, Error> {
        let reach = DrawerReach {
            access: DrawerAccess::Read,
            read: DatumKinds::Only(
                tags.map(|id| DatumTag::new(id).expect("a record id is a datum tag"))
                    .into(),
            ),
            write: DatumKinds::Only(Default::default()),
        };
        let handle = self
            .client()
            .call(
                RequestContext::root(),
                MintDocCapability {
                    capability: None,
                    rights: Rights::USE,
                    subject: None,
                    scope: DocScope {
                        drawers: [(DocId::new(capture.node().0), reach)].into(),
                        ..DocScope::default()
                    },
                },
            )
            .await?;
        Ok(Caller::new(self.0.clone(), handle.capability_id))
    }

    /// Publishes intxt's records as a record-only cartridge under the node's own publisher, installs
    /// it and enables it. Cabinet refuses a write of a record whose schema no enabled cartridge
    /// brings (`UnknownSchema`), so this comes before the first [`Self::create`].
    ///
    /// Safe to repeat: when the node already has this build's records installed and enabled it
    /// writes nothing. A node that installed another build's records is moved to this build's.
    pub async fn install(&self) -> Result<CartridgeId, Error> {
        self.install_records(&UNIVERSE).await
    }

    /// [`Self::install`] for `records`, which a test gives an earlier build's.
    async fn install_records(&self, records: &Universe) -> Result<CartridgeId, Error> {
        let client = self.client();
        let root = RequestContext::root;
        let (mut staging, mut enabled) = self.records(records).await?;
        let id = staging.id.clone();
        if enabled.is_none() {
            let held = client
                .call(root(), ListCartridges {})
                .await?
                .cartridges
                .into_iter()
                .find(|record| record.id == id);
            let versions = || held.iter().flat_map(|record| &record.versions);
            // An earlier install may have published this build and failed before installing it.
            let published = versions()
                .find(|held| held.version.0.build == staging.version.0.build)
                .map(|held| held.version.clone());
            let version = match published {
                Some(version) => version,
                None => {
                    // The registry orders versions by precedence, which ignores the build, so
                    // this one goes a patch after the highest it has held.
                    if let Some(highest) = versions().map(|held| held.version.0.patch).max() {
                        staging.version.0.patch = highest + 1;
                    }
                    let version = staging.version.clone();
                    let mut envelope = client.call(root(), staging).await?;
                    envelope.authority = Some("org.example.intxt".into());
                    envelope.name = Some("intxt".into());
                    envelope.nodule = Some(Nodule::default());
                    client
                        .call(root(), PublishCartridgeVersion { envelope })
                        .await?;
                    version
                }
            };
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
            // Whether the records stay enabled across a new pin is the node's to answer.
            enabled = client
                .call(
                    root(),
                    InstallCartridge {
                        cartridge: version_pin(doc_id, &version, heads),
                    },
                )
                .await?
                .install
                .nodule
                .map(|nodule| nodule.enabled);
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

    /// What this node would be asked to stage for `records`, and whether it has that build
    /// installed (`Some`) and enabled. Another build's install is `None`.
    ///
    /// The staging names intxt's cartridge under the node's own publisher and carries every
    /// record's Lexicon, which states what a value is, and a sidecar for each record that declares
    /// how the node stores it (`body.order` as a list, so concurrent appends merge). A record that
    /// declares no storage form needs none: every position keeps the plain JSON kind its Lexicon
    /// states.
    ///
    /// Its version is `0.1.0+<build>`. A published version never changes content, so the build
    /// names what is published (the first 16 hex of the BLAKE3 over the Lexicons and sidecars): a
    /// build with other records is another version without anybody raising a label.
    async fn records(
        &self,
        records: &Universe,
    ) -> Result<(StageCartridgeVersion, Option<bool>), Error> {
        let client = self.client();
        let publisher = client
            .call(RequestContext::root(), GetPublisher {})
            .await?
            .publisher;
        let schemas = intxt_core::cartridge::RecordSchemas::new(records);
        let version = schemas
            .version()
            .parse()
            .expect("a hex build makes a semver label");
        let build = schemas.build.clone();
        let object = |value: Value| serde_json::from_value(value).expect("a schema is an object");
        let lexicons: BTreeMap<_, _> = schemas
            .lexicons
            .into_iter()
            .map(|(nsid, file)| (nsid, object(file)))
            .collect();
        let sidecars: BTreeMap<_, _> = schemas
            .sidecars
            .into_iter()
            .map(|(nsid, document)| (nsid, object(document)))
            .collect();
        let staging = StageCartridgeVersion {
            id: CartridgeId::new(&publisher, "intxt").expect("`intxt` is a cartridge name"),
            version,
            lexicons,
            sidecars,
            components: Default::default(),
        };
        let installs = client
            .call(RequestContext::root(), ListCartridgeInstalls {})
            .await?
            .installs;
        // An install pins `org.example.daybook.cartridge/<version>`, and the version ends in the
        // build.
        let pinned = format!("+{build}");
        let enabled = installs
            .iter()
            .find(|record| {
                record.cartridge_id == staging.id
                    && record
                        .install
                        .cartridge
                        .location()
                        .reference()
                        .key()
                        .slot_bytes()
                        .ends_with(pinned.as_bytes())
            })
            .map(|record| {
                record
                    .install
                    .nodule
                    .as_ref()
                    .is_some_and(|nodule| nodule.enabled)
            });
        Ok((staging, enabled))
    }

    /// One attempt at a new intxt: a root drawer, and an index document the drawer owns, founded with
    /// the marker, title and empty body in one write named `command`.
    ///
    /// Both allocations are keyed by `command`, so after [`Error::AllocationUnknown`] calling this
    /// again with the same title and command finishes the intxt it started, and with a new command
    /// makes a second one. What an attempt that is never repeated can leave behind is a drawer with
    /// no index, which nothing reads as an intxt ([`Self::list`] leaves it out).
    ///
    /// Refuses with [`Error::NotInstalled`] before making anything when the records are missing.
    pub async fn create(
        &self,
        title: Title,
        command: CommandId,
    ) -> Result<(DrawerRef, DocId), Error> {
        if self.records(&UNIVERSE).await?.1 != Some(true) {
            return Err(Error::NotInstalled);
        }
        let drawer = self
            .client()
            .call(
                RequestContext::root(),
                CreateDrawer {
                    command: step(&command, "root"),
                    capability: None,
                    accepts: None,
                },
            )
            .await
            .map_err(Error::allocation)?;
        let datums = [
            (Intxt::ID, serde_json::to_value(Intxt::default()).unwrap()),
            (Title::ID, serde_json::to_value(title).unwrap()),
            (Body::ID, serde_json::to_value(Body::default()).unwrap()),
        ]
        .map(|(tag, value)| (DatumKey::from_text(tag, "main").unwrap(), value));
        let index = self.found(&drawer, command, datums.into()).await?;
        Ok((drawer, index.doc_id))
    }

    /// Founds a document `drawer` owns and lists, holding `datums` from its first change.
    async fn found(
        &self,
        drawer: &DrawerRef,
        command: CommandId,
        datums: BTreeMap<DatumKey, Value>,
    ) -> Result<WriteReceipt, Error> {
        let client = self.client();
        // Docs names a drawer in a placement by its node key in a DocId slot.
        let placement = format!("owned {}", DocId::new(drawer.drawer.node().0));
        let handle = client
            .call(
                RequestContext::root(),
                MintDocCapability {
                    capability: None,
                    rights: Rights::USE,
                    subject: None,
                    scope: DocScope {
                        create: [placement.clone()].into(),
                        ..DocScope::default()
                    },
                },
            )
            .await?;
        client
            .call(
                RequestContext::root(),
                CreateDoc {
                    capability: handle.capability_id,
                    command,
                    placement,
                    datums,
                },
            )
            .await
            .map_err(Error::allocation)
    }

    /// Lists `doc`, which `source` owns, in `target`, which shares it with whoever `target` reaches.
    ///
    /// Each drawer has its own realm, and Cabinet lets no other realm's standing sign a listing: the
    /// target's realm must already read the document. So `source` first includes `target` at Read,
    /// which gives the target's members, this node's realm in it among them, Read over everything
    /// `source` owns. `source` must therefore hold nothing they may not see.
    ///
    /// The listing passes on the Read it was given, so the document is still only written through
    /// `source`, and cutting the inclusion there withdraws it.
    async fn share(
        &self,
        source: &DrawerRef,
        target: &DrawerRef,
        doc: DocId,
    ) -> Result<AddedDoc, Error> {
        let client = self.client();
        let handle = client
            .call(
                RequestContext::root(),
                MintHostCapability {
                    capability: None,
                    subject: None,
                    rights: Rights::USE,
                    scope: HostScope {
                        drawers: [
                            (source.drawer, DrawerAccess::Admin),
                            (target.drawer, DrawerAccess::Write),
                        ]
                        .into(),
                        ..HostScope::default()
                    },
                },
            )
            .await?;
        client
            .call(
                RequestContext::root(),
                ChangeLinks {
                    capability: handle.capability_id,
                    drawer: source.clone(),
                    change: LinkChange::Include {
                        parent: target.drawer,
                        level: MemberLevel::Read,
                        mode: LinkMode::Personal,
                    },
                },
            )
            .await?;
        Ok(client
            .call(
                RequestContext::root(),
                PutDoc {
                    capability: handle.capability_id,
                    request: AddDoc {
                        drawer: target.clone(),
                        doc,
                    },
                },
            )
            .await?)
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
        drawers.retain(|view| !matches!(view.standing, Standing::Lapsed));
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

/// The command of one named step of the operation `command` names. It is a digest because a command
/// id is bounded and `command` may already be that long.
fn step(command: &CommandId, part: &str) -> CommandId {
    CommandId::try_from(format!(
        "intxt-{part}-{}",
        blake3::hash(command.as_str().as_bytes()).to_hex()
    ))
    .expect("a short digest is a command id")
}

#[cfg(test)]
mod tests;
