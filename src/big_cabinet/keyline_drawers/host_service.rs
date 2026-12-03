//! The drawer service on Keyline as a hosted service ([`DrawerHostProtocol`]): the handlers over
//! [`KeylineDrawers`], and the capability wiring that decides who may call them.
//!
//! No method names an acting individual. A call presents a capability; [`DomainCapabilities`]
//! resolves it to who presents it, and [`Acting::for_invocation`](crate::hive::Acting) maps the
//! actor the call signs as to the individual of the hive that acts. Who may do what inside a drawer
//! is the authority graph's to decide, and the operations ask Keyline for the standing they need; a
//! capability's [`HostScope`] only narrows which drawers a handle may name and whether it may
//! create. The operator and an actor presenting its own identity are unscoped.

use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::authority::AuthorityProtocol;
use big_cabinet_core::authority::AuthorityServiceError;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Capability;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::AddInventory;
use big_cabinet_core::drawer::service::AddedInventory;
use big_cabinet_core::drawer::service::ChangeLinks;
use big_cabinet_core::drawer::service::ChangeListing;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DefaultDrawer;
use big_cabinet_core::drawer::service::DismissDrawer;
use big_cabinet_core::drawer::service::DrawerHostError;
use big_cabinet_core::drawer::service::DrawerHostMessage;
use big_cabinet_core::drawer::service::DrawerHostProtocol;
use big_cabinet_core::drawer::service::DrawerViews;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::KnowDrawer;
use big_cabinet_core::drawer::service::LinkChange;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::ListingChange;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::PrincipalKey;
use big_cabinet_core::drawer::service::PutDoc;
use big_cabinet_core::drawer::views::AddedDoc;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::Transport;
use service_utils_rs::ClientError;
use service_utils_rs::Envelope;
use service_utils_rs::Handler;
use service_utils_rs::Host;
use service_utils_rs::HttpMetadata;
use service_utils_rs::RequestContext;
use service_utils_rs::ResponseEnvelope;
use service_utils_rs::StopToken;
use sqlite_rs::Database;

use super::host::KeylineDrawers;
use super::host::HostError;
use super::listing::ListingError;
use super::members::DrawerError;
use crate::authority::DomainAuthority;
use crate::capability::DomainCapabilities;
use crate::capability::Invocation;
use crate::hive::Acting;
use crate::hive::Hive;
use crate::index::datum_set::DatumSetStore;

/// What the service is made of.
pub struct DrawerHostConfig {
    pub hive: Arc<Hive>,
    /// The node's one database (the hive's own).
    pub db: Database,
    pub acting: Acting,
    pub authority: Client<AuthorityProtocol>,
    /// The namespace this service mints its handles in.
    pub namespace: Namespace,
    /// The node's datum-set index: a doc joining or leaving a drawer is recorded in its frontier,
    /// which is how a poll that follows a drawer learns of it.
    pub index: Arc<DatumSetStore>,
}

#[derive(Clone)]
pub struct DrawerHostService {
    drawers: Arc<KeylineDrawers>,
    capabilities: DomainCapabilities,
    acting: Acting,
}

pub type DrawerHostHandler = Arc<DrawerHostService>;

/// A booted service: its host, and a client that calls it in process as the local node.
pub struct DrawerHost {
    pub host: Arc<Host<DrawerHostHandler>>,
    pub client: Client<DrawerHostProtocol>,
    /// The drawers in process, for an embedder that is the node itself (it needs no capability to
    /// call its own service). Calls through [`Self::client`] go through capabilities.
    pub drawers: Arc<KeylineDrawers>,
    acting: Acting,
}

impl DrawerHost {
    /// The individual that acts for calls the node makes on its own behalf.
    pub fn node_individual(&self) -> IndividualId {
        self.acting.for_node()
    }

    /// The default drawer of the node's own realm, created on first use: what node info reports.
    pub async fn node_default_drawer(&self) -> Result<DrawerRef, DrawerHostError> {
        self.drawers
            .default_drawer(self.acting.for_node())
            .await
            .map_err(|error| host_error(error, None))
    }

    /// Mint a handle narrowed to `scope` from the operator's (or a holder's) `authorization`, as the
    /// old service's `mint_drawer_capability` does.
    pub async fn mint_capability(
        &self,
        context: &RequestContext,
        authorization: big_cabinet_core::authority::Authorization,
        scope: HostScope,
        rights: Rights,
    ) -> Result<Capability, DrawerHostError> {
        self.client
            .call_with(
                context.child(),
                authorization.metadata(),
                MintHostCapability {
                    capability: None,
                    scope,
                    rights,
                    subject: None,
                },
            )
            .await
            .map_err(|error| match error {
                ClientError::Method(error) => error,
                ClientError::Transport { message, .. } => {
                    DrawerHostError::AuthorityUnavailable(message)
                }
            })
    }
}

fn authority_error(error: ClientError<AuthorityServiceError>) -> DrawerHostError {
    match error {
        ClientError::Method(AuthorityServiceError::Context(error)) => error.into(),
        ClientError::Method(
            AuthorityServiceError::InvalidCapability
            | AuthorityServiceError::Unauthorized
            | AuthorityServiceError::UnrecognizedActor,
        ) => DrawerHostError::Denied,
        ClientError::Method(error) => DrawerHostError::Authority(error),
        ClientError::Transport { message, .. } => DrawerHostError::AuthorityUnavailable(message),
    }
}

/// The wire form of what a layer below said. Standing the operation needs and a drawer this node
/// cannot read are the caller's to act on; everything else is the node's own failure.
fn host_error(error: HostError, drawer: Option<&DrawerRef>) -> DrawerHostError {
    let unknown = |reference: Option<&DrawerRef>, error: &HostError| match reference {
        Some(reference) => DrawerHostError::UnknownDrawer(reference.clone()),
        None => DrawerHostError::Failed(error.to_string()),
    };
    match &error {
        HostError::Drawer(DrawerError::Denied { needs }) => {
            DrawerHostError::NeedsStanding {
                needs: needs.clone(),
            }
        }
        HostError::Drawer(DrawerError::NoRole(role)) => DrawerHostError::NoRole(role.clone()),
        HostError::Drawer(DrawerError::Absent | DrawerError::NotADescriptor) => {
            unknown(drawer, &error)
        }
        HostError::NotADoc(doc) => DrawerHostError::InvalidDoc(doc.clone()),
        HostError::Storage(_)
        | HostError::Listing(ListingError::Storage(_) | ListingError::Index(_))
        | HostError::Drawer(_)
        | HostError::Found(_)
        | HostError::Doc(_) => DrawerHostError::Failed(error.to_string()),
    }
}

fn individual_key(key: PrincipalKey) -> Result<Identifier, DrawerHostError> {
    Identifier::from_bytes(key.0).map_err(|_| DrawerHostError::InvalidKey(key))
}

fn document(doc: &DocId) -> Result<keyhive_core::principal::document::id::DocumentId, DrawerHostError> {
    crate::hive::document_id(doc).map_err(|_| DrawerHostError::InvalidDoc(doc.clone()))
}

/// Who calls, and which individual acts for the call.
struct Caller {
    authority: DomainAuthority<HostScope>,
    individual: IndividualId,
}

impl Caller {
    /// A scoped handle may name only the drawers its scope lists, and act on one only at the level
    /// the scope gives it: `Read` to open, `Write` to put docs, `Admin` to change members, links and
    /// the listing.
    fn names(&self, drawer: DrawerId, needs: DrawerAccess) -> Result<(), DrawerHostError> {
        match &self.authority {
            DomainAuthority::Scoped(scope) if scope.drawers.get(&drawer) < Some(&needs) => {
                Err(DrawerHostError::Denied)
            }
            _ => Ok(()),
        }
    }

    fn may_create(&self) -> Result<(), DrawerHostError> {
        match &self.authority {
            DomainAuthority::Scoped(scope) if !scope.create => Err(DrawerHostError::Denied),
            _ => Ok(()),
        }
    }
}

impl DrawerHostService {
    async fn caller(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        capability: Option<CapId>,
    ) -> Result<Caller, DrawerHostError> {
        let invocation: Invocation<HostScope> = match capability {
            Some(capability) => self.capabilities.resolve(context, metadata, capability).await,
            // no handle: the request's own credential, which is how the operator calls
            None => self.capabilities.minter(context, metadata, None).await,
        }
        .map_err(authority_error)?;
        Ok(Caller {
            individual: self.acting.for_invocation(&invocation.signer),
            authority: invocation.authority,
        })
    }

    async fn mint(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: MintHostCapability,
    ) -> Result<Capability, DrawerHostError> {
        let caller = self
            .capabilities
            .minter::<HostScope>(context, metadata, params.capability)
            .await
            .map_err(authority_error)?;
        if !caller.rights.contains(Rights::NARROW) || !params.rights.is_subset_of(caller.rights) {
            return Err(DrawerHostError::Denied);
        }
        if let DomainAuthority::Scoped(held) = &caller.authority
            && !params.scope.is_within(held)
        {
            return Err(DrawerHostError::Denied);
        }
        self.capabilities
            .mint(
                context,
                &caller,
                params.subject,
                params.scope,
                params.rights,
                Vec::new(),
            )
            .await
            .map_err(authority_error)
    }

    async fn create(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: CreateDrawer,
    ) -> Result<DrawerRef, DrawerHostError> {
        let caller = self.caller(context, metadata, params.capability.into()).await?;
        caller.may_create()?;
        let reference = self
            .drawers
            .create(
                caller.individual,
                params.accepts.unwrap_or_else(DocKind::everything),
                false,
            )
            .await
            .map_err(|error| host_error(error, None))?;
        Ok(reference)
    }

    async fn default_drawer(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: DefaultDrawer,
    ) -> Result<DrawerRef, DrawerHostError> {
        let caller = self.caller(context, metadata, params.capability.into()).await?;
        caller.may_create()?;
        self.drawers
            .default_drawer(caller.individual)
            .await
            .map_err(|error| host_error(error, None))
    }

    async fn list(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ListDrawers,
    ) -> Result<DrawerViews, DrawerHostError> {
        let caller = self.caller(context, metadata, params.capability.into()).await?;
        let mut drawers = self
            .drawers
            .list_drawers(caller.individual)
            .await
            .map_err(|error| host_error(error, None))?;
        if let DomainAuthority::Scoped(scope) = &caller.authority {
            drawers.retain(|view| scope.drawers.contains_key(&view.drawer.drawer));
        }
        Ok(DrawerViews { drawers })
    }

    async fn know(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: KnowDrawer,
    ) -> Result<(), DrawerHostError> {
        let caller = self.caller(context, metadata, params.capability.into()).await?;
        caller.names(params.drawer.drawer, DrawerAccess::Write)?;
        self.drawers
            .know(caller.individual, params.drawer.clone(), params.realm_default)
            .await
            .map_err(|error| host_error(error, Some(&params.drawer)))
    }

    async fn dismiss(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: DismissDrawer,
    ) -> Result<(), DrawerHostError> {
        let caller = self.caller(context, metadata, params.capability.into()).await?;
        caller.names(params.drawer, DrawerAccess::Write)?;
        self.drawers
            .dismiss(caller.individual, params.drawer)
            .await
            .map_err(|error| host_error(error, None))
    }

    async fn put_doc(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: PutDoc,
    ) -> Result<AddedDoc, DrawerHostError> {
        let caller = self.caller(context, metadata, params.capability.into()).await?;
        caller.names(params.request.drawer.drawer, DrawerAccess::Write)?;
        let drawer = params.request.drawer.clone();
        self.drawers
            .add_doc(caller.individual, params.request)
            .await
            .map_err(|error| host_error(error, Some(&drawer)))
    }

    async fn change_members(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ChangeMembers,
    ) -> Result<(), DrawerHostError> {
        let caller = self.caller(context, metadata, params.capability.into()).await?;
        caller.names(params.drawer.drawer, DrawerAccess::Admin)?;
        let mut open = self
            .drawers
            .get(caller.individual, params.drawer.clone())
            .await
            .map_err(|error| host_error(error, Some(&params.drawer)))?;
        let outcome = match params.change {
            MemberChange::AddMember { who, level } => {
                open.add_member(individual_key(who)?, level).await
            }
            MemberChange::InviteProvisionally { who, level } => {
                open.invite_provisionally(individual_key(who)?, level).await
            }
            MemberChange::RemoveMember { who } => open.remove_member(individual_key(who)?).await,
            MemberChange::SetLevel { who, level } => {
                open.set_level(individual_key(who)?, level).await
            }
            MemberChange::AddCurator { who } => open.add_curator(individual_key(who)?).await,
            MemberChange::RemoveCurator { who } => open.remove_curator(individual_key(who)?).await,
            MemberChange::AddMemberManager { who } => {
                open.add_member_manager(individual_key(who)?).await
            }
            MemberChange::RemoveMemberManager { who } => open.rotate(individual_key(who)?).await,
            MemberChange::AddRelay { who } => open.add_relay(individual_key(who)?).await,
            MemberChange::RemoveRelay { who } => open.remove_relay(individual_key(who)?).await,
        };
        outcome.map_err(|error| host_error(error.into(), Some(&params.drawer)))
    }

    async fn change_links(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ChangeLinks,
    ) -> Result<(), DrawerHostError> {
        let caller = self.caller(context, metadata, params.capability.into()).await?;
        caller.names(params.drawer.drawer, DrawerAccess::Admin)?;
        let mut open = self
            .drawers
            .get(caller.individual, params.drawer.clone())
            .await
            .map_err(|error| host_error(error, Some(&params.drawer)))?;
        let outcome = match params.change {
            LinkChange::AddLinksRole => open.add_links_role().await,
            LinkChange::Include {
                parent,
                level,
                through_links,
            } => {
                caller.names(parent, DrawerAccess::Read)?;
                open.include(parent, level, through_links).await
            }
            LinkChange::Cut {
                parent,
                through_links,
            } => open.cut(parent, through_links).await,
        };
        outcome.map_err(|error| host_error(error.into(), Some(&params.drawer)))
    }

    async fn add_inventory(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: AddInventory,
    ) -> Result<AddedInventory, DrawerHostError> {
        let caller = self.caller(context, metadata, params.capability.into()).await?;
        caller.names(params.drawer.drawer, DrawerAccess::Admin)?;
        let mut open = self
            .drawers
            .get(caller.individual, params.drawer.clone())
            .await
            .map_err(|error| host_error(error, Some(&params.drawer)))?;
        let doc = open
            .add_inventory(&params.name)
            .await
            .map_err(|error| host_error(error.into(), Some(&params.drawer)))?;
        Ok(AddedInventory { doc })
    }

    async fn change_listing(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ChangeListing,
    ) -> Result<(), DrawerHostError> {
        let caller = self.caller(context, metadata, params.capability.into()).await?;
        caller.names(params.drawer.drawer, DrawerAccess::Admin)?;
        let open = self
            .drawers
            .get(caller.individual, params.drawer.clone())
            .await
            .map_err(|error| host_error(error, Some(&params.drawer)))?;
        let outcome = match &params.change {
            ListingChange::Attest { doc } => open.attest(document(doc)?).await,
            ListingChange::Delist { doc } => open.delist(document(doc)?).await,
            ListingChange::DismissLapsed { doc } => {
                return self
                    .drawers
                    .dismiss_entry(params.drawer.drawer, doc)
                    .await
                    .map_err(|error| host_error(error, Some(&params.drawer)));
            }
        };
        outcome.map_err(|error| host_error(error.into(), Some(&params.drawer)))
    }
}

macro_rules! handle {
    ($($request:ident => $reply:ty, $method:ident;)*) => {$(
        impl Handler<$request> for DrawerHostService {
            async fn call(
                &self,
                request: Envelope<$request>,
            ) -> Result<ResponseEnvelope<$reply>, DrawerHostError> {
                Ok(self
                    .$method(&request.context, &request.metadata, request.params)
                    .await?
                    .into())
            }
        }
    )*};
}

handle! {
    MintHostCapability => Capability, mint;
    CreateDrawer => DrawerRef, create;
    DefaultDrawer => DrawerRef, default_drawer;
    ListDrawers => DrawerViews, list;
    KnowDrawer => (), know;
    DismissDrawer => (), dismiss;
    PutDoc => AddedDoc, put_doc;
    ChangeMembers => (), change_members;
    ChangeLinks => (), change_links;
    ChangeListing => (), change_listing;
    AddInventory => AddedInventory, add_inventory;
}

service_utils_rs::bind_service_protocol! {
    pub struct DrawerHostBinding for DrawerHostProtocol => DrawerHostMessage {
        unary {
            MintHostCapability(MintHostCapability),
            CreateDrawer(CreateDrawer),
            DefaultDrawer(DefaultDrawer),
            ListDrawers(ListDrawers),
            KnowDrawer(KnowDrawer),
            DismissDrawer(DismissDrawer),
            PutDoc(PutDoc),
            ChangeMembers(ChangeMembers),
            ChangeLinks(ChangeLinks),
            ChangeListing(ChangeListing),
            AddInventory(AddInventory)
        }
        stream {}
    }
}

/// Boot the service beside the old drawer service: open [`KeylineDrawers`] on the node's database and host
/// the handlers. The stop token stops the host first, then retires the service's capability
/// namespace.
pub async fn boot_host(
    config: DrawerHostConfig,
) -> Result<(DrawerHost, StopToken), DrawerHostError> {
    let capabilities = DomainCapabilities::new(
        config.authority,
        config.namespace,
        "DrawerHostService/scope/v1/",
    );
    let namespace_stop = capabilities.stop_token();
    let drawers = Arc::new(
        KeylineDrawers::open(&config.hive, config.db, config.index)
            .await
            .map_err(|error| host_error(error, None))?,
    );
    let service = Arc::new(DrawerHostService {
        drawers: Arc::clone(&drawers),
        capabilities,
        acting: config.acting,
    });
    let (host, host_stop) = Host::new(service);
    let client = Client::new(Transport::direct(
        DrawerHostBinding::new(Arc::clone(&host)),
        service_utils_rs::CallOrigin::LocalNode,
    ));
    Ok((
        DrawerHost {
            host,
            client,
            drawers,
            acting: config.acting,
        },
        host_stop.then(namespace_stop),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyline_drawers::test_hive::hive_with_db;
    use big_cabinet_core::authority::Authorization;
    use big_cabinet_core::authority::OpenActor;
    use big_cabinet_core::drawer::views::EntryKind;
    use big_cabinet_core::drawer::views::MemberLevel;
    use big_cabinet_core::drawer::views::Standing;
    use keyline::power::Power;
    use secret_utils_rs::SecretStore;
    use sqlite_rs::SqliteRuntime;

    #[tokio::test(flavor = "multi_thread")]
    async fn the_service_acts_as_the_calls_individual_and_scoped_handles_only_narrow() {
        let (hive, db, who) = hive_with_db(&[1, 2]).await;
        let keyring =
            keyring_core::mock::Store::new().unwrap() as Arc<keyring_core::CredentialStore>;
        let secrets = SecretStore::boot_with_store(keyring).await.unwrap();
        let runtime = Arc::new(SqliteRuntime::new(Default::default()));
        let (authority, authority_stop) =
            crate::authority::boot(&secrets, "test-node", [7; 32], runtime.ephemeral(&[]).unwrap())
                .await
                .unwrap();
        let actor = authority
            .client
            .call(
                RequestContext::root(),
                OpenActor {
                    parent: authority.root,
                    path: "drawer-host".into(),
                    rights: Rights::all(),
                },
            )
            .await
            .unwrap();
        let namespace = authority
            .service
            .open_namespace(actor.actor.actor_id)
            .await
            .unwrap();
        let (service, stop) = boot_host(DrawerHostConfig {
            hive: Arc::clone(&hive),
            index: crate::keyline_drawers::test_hive::index(&db).await,
            db,
            acting: Acting::node(who[0]),
            authority: authority.client.clone(),
            namespace,
        })
        .await
        .unwrap();
        let operator = Authorization::identity(authority.root);
        let client = &service.client;
        let call = RequestContext::root;
        // Every call presents a handle this service minted: the operator mints them from its
        // credential, so the request names no individual and no scope is implied.
        let mint = async |drawers: Vec<DrawerId>, create: bool| {
            client
                .call_with(
                    call(),
                    operator.metadata(),
                    MintHostCapability {
                        capability: None,
                        scope: HostScope {
                            drawers: drawers.into_iter().map(|drawer| (drawer, DrawerAccess::Admin)).collect(),
                            create,
                        },
                        rights: Rights::USE | Rights::NARROW,
                        subject: None,
                    },
                )
                .await
                .unwrap()
                .capability_id
        };

        let creator = mint(Vec::new(), true).await;
        let as_creator = Authorization::identity(creator);
        let default = client
            .call_with(call(), as_creator.metadata(), DefaultDrawer { capability: Some(creator) })
            .await
            .unwrap();
        let again = client
            .call_with(call(), as_creator.metadata(), DefaultDrawer { capability: Some(creator) })
            .await
            .unwrap();
        assert_eq!(default, again, "the call's individual owns one default drawer");
        let other = client
            .call_with(
                call(),
                as_creator.metadata(),
                CreateDrawer { capability: Some(creator), accepts: None },
            )
            .await
            .unwrap();

        // the operator's own credential lists everything the acting individual stands in, with no handle
        let everything = client
            .call_with(call(), operator.metadata(), ListDrawers { capability: None })
            .await
            .unwrap();
        assert_eq!(everything.drawers.len(), 2);

        // a handle narrowed to one drawer names it and sees it; the individual acting is the node's
        let handle = mint(vec![default.drawer], false).await;
        let as_handle = Authorization::identity(handle);
        let listed = client
            .call_with(call(), as_handle.metadata(), ListDrawers { capability: Some(handle) })
            .await
            .unwrap();
        assert_eq!(listed.drawers.len(), 1, "the other drawer is not in scope");
        assert_eq!(listed.drawers[0].standing, Standing::Owner);
        assert!(listed.drawers[0].realm_default);

        // the acting individual signs what the call changes, and Keyline decides standing
        let bob = drawer_key_of(&who[1]);
        client
            .call_with(
                call(),
                as_handle.metadata(),
                ChangeMembers {
                    capability: handle,
                    drawer: default.clone(),
                    change: MemberChange::AddMember { who: bob, level: MemberLevel::Edit },
                },
            )
            .await
            .unwrap();
        let power = hive
            .agent_access_on(
                Identifier::from(who[1]),
                Identifier::from_bytes(default.drawer.node().0).unwrap(),
            )
            .await;
        assert!(power >= Some(Power::Edit));
        let added = client
            .call_with(
                call(),
                as_handle.metadata(),
                PutDoc {
                    capability: handle,
                    request: big_cabinet_core::drawer::views::AddDoc {
                        drawer: default.clone(),
                        doc: None,
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!((added.kind, added.listed), (EntryKind::Owned, true));

        // a narrowed handle names nothing outside its scope, cannot create, and cannot mint wider
        let denied = client
            .call_with(
                call(),
                as_handle.metadata(),
                ChangeMembers {
                    capability: handle,
                    drawer: other,
                    change: MemberChange::RemoveMember { who: bob },
                },
            )
            .await;
        assert!(matches!(denied, Err(ClientError::Method(DrawerHostError::Denied))), "{denied:?}");
        let created = client
            .call_with(
                call(),
                as_handle.metadata(),
                CreateDrawer { capability: Some(handle), accepts: None },
            )
            .await;
        assert!(matches!(created, Err(ClientError::Method(DrawerHostError::Denied))), "{created:?}");
        let wider = client
            .call_with(
                call(),
                as_handle.metadata(),
                MintHostCapability {
                    capability: Some(handle),
                    scope: HostScope { drawers: Default::default(), create: true },
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await;
        assert!(wider.is_err(), "{wider:?}");

        // a read-level handle lists and opens the drawer but puts no doc in it and changes no members
        let reader = client
            .call_with(
                call(),
                operator.metadata(),
                MintHostCapability {
                    capability: None,
                    scope: HostScope {
                        drawers: [(default.drawer, DrawerAccess::Read)].into(),
                        create: false,
                    },
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .unwrap()
            .capability_id;
        let as_reader = Authorization::identity(reader);
        let listed = client
            .call_with(call(), as_reader.metadata(), ListDrawers { capability: Some(reader) })
            .await
            .unwrap();
        assert_eq!(listed.drawers.len(), 1);
        let put = client
            .call_with(
                call(),
                as_reader.metadata(),
                PutDoc {
                    capability: reader,
                    request: big_cabinet_core::drawer::views::AddDoc { drawer: default.clone(), doc: None },
                },
            )
            .await;
        assert!(matches!(put, Err(ClientError::Method(DrawerHostError::Denied))), "{put:?}");
        let members = client
            .call_with(
                call(),
                as_reader.metadata(),
                ChangeMembers {
                    capability: reader,
                    drawer: default.clone(),
                    change: MemberChange::RemoveMember { who: bob },
                },
            )
            .await;
        assert!(matches!(members, Err(ClientError::Method(DrawerHostError::Denied))), "{members:?}");

        drop(service);
        stop.stop().await;
        authority_stop.stop().await;
        hive.shutdown().await;
    }

    fn drawer_key_of(who: &IndividualId) -> big_cabinet_core::drawer::GroupKey {
        big_cabinet_core::drawer::GroupKey(Identifier::from(*who).to_bytes())
    }
}
