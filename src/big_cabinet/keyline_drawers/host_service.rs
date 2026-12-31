//! The drawer service on Keyline as a hosted service ([`DrawersProtocol`]): the handlers over
//! [`KeylineDrawers`], and the capability wiring that decides who may call them.

use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::authority::AuthorityProtocol;
use big_cabinet_core::authority::AuthorityServiceError;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Capability;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::Level;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::service::AddEntry;
use big_cabinet_core::drawer::service::AddInventory;
use big_cabinet_core::drawer::service::Added;
use big_cabinet_core::drawer::service::AddedInventory;
use big_cabinet_core::drawer::service::ChangeLinks;
use big_cabinet_core::drawer::service::ChangeListing;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::ChangeProfile;
use big_cabinet_core::drawer::service::ChangeText;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DefaultDrawer;
use big_cabinet_core::drawer::service::DescribeDrawer;
use big_cabinet_core::drawer::service::DescribeProfile;
use big_cabinet_core::drawer::service::DescribedProfile;
use big_cabinet_core::drawer::service::DismissDrawer;
use big_cabinet_core::drawer::service::DrawerHandle;
use big_cabinet_core::drawer::service::DrawerInvites;
use big_cabinet_core::drawer::service::DrawerMembers;
use big_cabinet_core::drawer::service::DrawerMetadata;
use big_cabinet_core::drawer::service::DrawerViews;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::DrawersMessage;
use big_cabinet_core::drawer::service::DrawersProtocol;
use big_cabinet_core::drawer::service::EntryError;
use big_cabinet_core::drawer::service::EntryPage;
use big_cabinet_core::drawer::service::FetchProfile;
use big_cabinet_core::drawer::service::FetchedProfile;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::InventoryMetadata;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::LinkChange;
use big_cabinet_core::drawer::service::LinkMode;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::ListEntries;
use big_cabinet_core::drawer::service::ListInvites;
use big_cabinet_core::drawer::service::ListMembers;
use big_cabinet_core::drawer::service::ListSubmittedBids;
use big_cabinet_core::drawer::service::ListingChange;
use big_cabinet_core::drawer::service::ManageInvite;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::OpenInvite;
use big_cabinet_core::drawer::service::OpenedInvite;
use big_cabinet_core::drawer::service::OwnProfile;
use big_cabinet_core::drawer::service::PrepareAdmission;
use big_cabinet_core::drawer::service::PreparedAdmission;
use big_cabinet_core::drawer::service::PresentProfile;
use big_cabinet_core::drawer::service::PrincipalKey;
use big_cabinet_core::drawer::service::PutDoc;
use big_cabinet_core::drawer::service::RemoveEntry;
use big_cabinet_core::drawer::service::Removed;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::service::SubmittedBids;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::drawer::views::AddedDoc;
use big_cabinet_core::drawer::views::Permitted;
use keyhive_crypto::identifier::Identifier;
use secret_utils_rs::SecretStore;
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

use super::host::HostError;
use super::host::KeylineDrawers;
use super::invites::InviteHostError;
use super::invites::InviteNetwork;
use super::listing::ListingError;
use super::members::DrawerError;
use super::placement::Placement;
use super::realm::RealmError;
use super::titles::DrawerText;
use crate::authority::DomainAuthority;
use crate::capability::DomainCapabilities;
use crate::capability::Invocation;
use crate::hive::Hive;
use crate::index::datum_set::DatumSetStore;

#[cfg(test)]
#[path = "host_service_tests.rs"]
pub(super) mod tests;

/// What the service is made of.
pub struct DrawersConfig {
    pub hive: Arc<Hive>,
    pub db: Database,
    pub secrets: Arc<SecretStore>,
    pub node: String,
    pub authority: Client<AuthorityProtocol>,
    pub namespace: Namespace,
    pub index: Arc<DatumSetStore>,
    pub invite_net: Arc<dyn InviteNetwork>,
}

#[derive(Clone)]
pub struct DrawersService {
    drawers: Arc<KeylineDrawers>,
    capabilities: DomainCapabilities,
}

pub type DrawersHandler = Arc<DrawersService>;

/// A booted service: its host, and a client that calls it in process as the local node.
pub struct Drawers {
    pub host: Arc<Host<DrawersHandler>>,
    pub client: Client<DrawersProtocol>,
    pub drawers: Arc<KeylineDrawers>,
}

impl Drawers {
    /// The default drawer of the node's own realm, created on first use: what node info reports.
    pub async fn node_default_drawer(&self) -> Result<DrawerRef, DrawersError> {
        self.drawers
            .default_drawer()
            .await
            .map_err(|error| host_error(error, None))
    }

    /// The drawer of the node's own documents, created on first use.
    pub async fn node_system_drawer(&self) -> Result<DrawerRef, DrawersError> {
        Placement::system(Arc::clone(&self.drawers))
            .await
            .map(|placement| placement.reference().clone())
            .map_err(|error| host_error(error, None))
    }

    /// Mint a handle narrowed to `scope` from the operator's (or a holder's) `authorization`.
    pub async fn mint_capability(
        &self,
        context: &RequestContext,
        authorization: big_cabinet_core::authority::Authorization,
        scope: HostScope,
        rights: Rights,
    ) -> Result<Capability, DrawersError> {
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
                ClientError::Transport { .. } => DrawersError::AuthorityUnavailable,
            })
    }
}

fn authority_error(error: ClientError<AuthorityServiceError>) -> DrawersError {
    match error {
        ClientError::Method(AuthorityServiceError::Context(error)) => error.into(),
        ClientError::Method(
            AuthorityServiceError::InvalidCapability
            | AuthorityServiceError::Unauthorized
            | AuthorityServiceError::UnrecognizedActor
            | AuthorityServiceError::Escalation
            | AuthorityServiceError::ActorNotFound
            | AuthorityServiceError::InvalidActorPath,
        ) => DrawersError::Denied,
        ClientError::Method(
            AuthorityServiceError::Storage(_)
            | AuthorityServiceError::StateCorrupt(_)
            | AuthorityServiceError::Claim(_),
        )
        | ClientError::Transport { .. } => DrawersError::AuthorityUnavailable,
    }
}

fn host_error(error: HostError, drawer: Option<DrawerId>) -> DrawersError {
    // This enum is returned directly to local clients too. Redacting Display alone
    // would still expose private storage diagnostics and invitation material.
    match &error {
        HostError::Drawer(DrawerError::Denied { .. }) => DrawersError::Denied,
        HostError::Drawer(DrawerError::NotAMember(who)) => DrawersError::NotAMember(*who),
        HostError::Drawer(DrawerError::NoRole(_) | DrawerError::UnknownRotationRole(_)) => {
            DrawersError::OperationUnavailable
        }
        HostError::Drawer(
            DrawerError::Absent | DrawerError::Unreadable | DrawerError::NotADescriptor,
        )
        | HostError::NoRealm(_) => drawer.map_or(DrawersError::Failed, DrawersError::UnknownDrawer),
        HostError::NoSensitiveRoot(_) => DrawersError::OperationUnavailable,
        HostError::Realm(RealmError::System(_)) => DrawersError::SystemDrawer,
        HostError::NotListed(doc) => DrawersError::NotListed { doc: doc.clone() },
        HostError::NotADoc(doc) => DrawersError::InvalidDoc(doc.clone()),
        HostError::Invite(InviteHostError::InvalidLink(_)) => DrawersError::InvalidInviteLink,
        HostError::Invite(InviteHostError::NotFound(_)) => DrawersError::InviteNotFound,
        HostError::Invite(InviteHostError::Closed) => DrawersError::InviteClosed,
        HostError::Invite(InviteHostError::Expired) => DrawersError::InviteExpired,
        HostError::Invite(InviteHostError::DuplicateBid) => DrawersError::DuplicateInviteBid,
        HostError::Invite(InviteHostError::AmbiguousBid(_)) => DrawersError::AmbiguousInviteBid,
        HostError::Invite(InviteHostError::MotherUnavailable) => DrawersError::HostingUnavailable,
        HostError::Invite(InviteHostError::Failed(_)) => DrawersError::Failed,
        HostError::Commands(big_cabinet_core::doc::DocsError::CommandInFlight { command }) => {
            DrawersError::CommandInFlight {
                command: command.clone(),
            }
        }
        HostError::Commands(big_cabinet_core::doc::DocsError::CommandReused { command }) => {
            DrawersError::CommandReused {
                command: command.clone(),
            }
        }
        HostError::Entry(EntryError::Denied { .. }) => DrawersError::Denied,
        HostError::Entry(EntryError::Unavailable) => DrawersError::AuthorityUnavailable,
        HostError::Entry(EntryError::SharedButNotAdded { share }) => {
            DrawersError::SharedButNotAdded {
                share: share.clone(),
            }
        }
        HostError::Entry(EntryError::CommandReused { command }) => DrawersError::CommandReused {
            command: command.clone(),
        },
        HostError::Entry(EntryError::CommandInFlight { command }) => {
            DrawersError::CommandInFlight {
                command: command.clone(),
            }
        }
        HostError::Entry(EntryError::NotFound) => {
            drawer.map_or(DrawersError::Failed, DrawersError::UnknownDrawer)
        }
        HostError::Entry(EntryError::Invalid) => DrawersError::InvalidRequest,
        HostError::Commands(_)
        | HostError::Storage(_)
        | HostError::Listing(ListingError::Storage(_) | ListingError::Index(_))
        | HostError::Drawer(_)
        | HostError::Found(_)
        | HostError::Realm(_)
        | HostError::Proxy(_)
        | HostError::Doc(_) => DrawersError::Failed,
    }
}

fn individual_key(key: PrincipalKey) -> Result<Identifier, DrawersError> {
    Identifier::from_bytes(key.0).map_err(|_| DrawersError::InvalidKey(key))
}

fn document(
    doc: &DocId,
) -> Result<keyhive_core::principal::document::id::DocumentId, DrawersError> {
    crate::hive::document_id(doc).map_err(|_| DrawersError::InvalidDoc(doc.clone()))
}

struct Caller {
    actor: big_cabinet_core::dmeta::Uuid7,
    origin: Option<big_cabinet_core::dmeta::Uuid7>,
    authority: DomainAuthority<HostScope>,
}

impl Caller {
    fn names(&self, drawer: DrawerId, needs: DrawerAccess) -> Result<(), DrawersError> {
        match &self.authority {
            DomainAuthority::Scoped(scope)
                if !scope.drawer_steward && scope.drawers.get(&drawer) < Some(&needs) =>
            {
                Err(DrawersError::Denied)
            }
            _ => Ok(()),
        }
    }

    /// Cut what this node may do in `drawer` down to what the caller may ask of it.
    fn narrow(&self, drawer: DrawerId, permitted: &mut Permitted) {
        if self.names(drawer, DrawerAccess::Admin).is_err() {
            permitted.grant.clear();
            permitted.remove.clear();
        }
        if self.names(drawer, DrawerAccess::Write).is_err() {
            *permitted = Permitted::default();
        }
    }

    /// Whether the caller may show and change who this node's person is. The profile is one for all
    /// drawers, so a handle to some of them does not cover it.
    fn speaks_for_the_person(&self) -> Result<(), DrawersError> {
        match &self.authority {
            DomainAuthority::Scoped(scope) if !scope.drawer_steward => Err(DrawersError::Denied),
            _ => Ok(()),
        }
    }

    fn may_create(&self) -> Result<(), DrawersError> {
        match &self.authority {
            DomainAuthority::Scoped(scope) if !scope.create && !scope.drawer_steward => {
                Err(DrawersError::Denied)
            }
            _ => Ok(()),
        }
    }
}

impl DrawersService {
    async fn caller(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        capability: Option<CapId>,
    ) -> Result<Caller, DrawersError> {
        let invocation: Invocation<HostScope> = match capability {
            Some(capability) => {
                self.capabilities
                    .resolve(context, metadata, capability)
                    .await
            }
            None => self.capabilities.minter(context, metadata, None).await,
        }
        .map_err(authority_error)?;
        Ok(Caller {
            actor: invocation.signer.actor_id,
            origin: invocation.originating_actor,
            authority: invocation.authority,
        })
    }

    async fn mint(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: MintHostCapability,
    ) -> Result<Capability, DrawersError> {
        let caller = self
            .capabilities
            .minter::<HostScope>(context, metadata, params.capability)
            .await
            .map_err(authority_error)?;
        if !caller.rights.contains(Rights::NARROW) || !params.rights.is_subset_of(caller.rights) {
            return Err(DrawersError::Denied);
        }
        if let DomainAuthority::Scoped(held) = &caller.authority
            && !params.scope.is_within(held)
        {
            return Err(DrawersError::Denied);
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
    ) -> Result<DrawerHandle, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.may_create()?;
        let mut accepts = params.accepts.unwrap_or_else(DocKind::everything);
        accepts.sort();
        accepts.dedup();
        let digest =
            crate::doc::pipeline::digest(&("createDrawer", caller.actor, caller.origin, &accepts));
        let created = self
            .drawers
            .create_once(params.command, caller.actor, digest, accepts)
            .await
            .map_err(|error| host_error(error, None))?;
        Ok(DrawerHandle {
            drawer: created.drawer,
        })
    }

    async fn default_drawer(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: DefaultDrawer,
    ) -> Result<DrawerHandle, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.may_create()?;
        let default = self
            .drawers
            .default_drawer()
            .await
            .map_err(|error| host_error(error, None))?;
        Ok(DrawerHandle {
            drawer: default.drawer,
        })
    }

    async fn list(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ListDrawers,
    ) -> Result<DrawerViews, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        let mut drawers = self
            .drawers
            .list_drawers()
            .await
            .map_err(|error| host_error(error, None))?;
        if let DomainAuthority::Scoped(scope) = &caller.authority {
            drawers.retain(|view| scope.drawer_steward || scope.drawers.contains_key(&view.drawer));
        }
        for view in &mut drawers {
            caller.narrow(view.drawer, &mut view.permitted);
            view.title = self
                .drawers
                .drawer_text(view.drawer)
                .await
                .map_err(|error| host_error(error, Some(view.drawer)))?
                .title;
        }
        Ok(DrawerViews { drawers })
    }

    async fn describe(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: DescribeDrawer,
    ) -> Result<DrawerMetadata, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.names(params.drawer, DrawerAccess::Read)?;
        let open = self
            .drawers
            .open_drawer(params.drawer)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))?;
        let DrawerText { title, description } = self
            .drawers
            .drawer_text(params.drawer)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))?;
        let system = self
            .drawers
            .realms()
            .realm_entry(params.drawer)
            .await
            .map_err(|error| host_error(error.into(), Some(params.drawer)))?
            .is_some_and(|entry| entry.system);
        let descriptor = open.descriptor();
        Ok(DrawerMetadata {
            drawer: descriptor.drawer_id(),
            title,
            description,
            accepts: descriptor.accepts.clone(),
            realm_default: descriptor.realm_default,
            system,
            managed_links: descriptor.role(&RoleKind::Links).is_some(),
            inventories: descriptor
                .inventories
                .iter()
                .map(|inventory| InventoryMetadata {
                    name: inventory.name.clone(),
                    doc: inventory.doc.clone(),
                })
                .collect(),
        })
    }

    async fn list_members(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ListMembers,
    ) -> Result<DrawerMembers, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.names(params.drawer, DrawerAccess::Read)?;
        let members = self
            .drawers
            .list_members(params.drawer)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))?;
        let you = self
            .drawers
            .realm(params.drawer)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))?
            .group;
        Ok(DrawerMembers {
            drawer: params.drawer,
            you,
            members,
        })
    }

    async fn list_entries(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ListEntries,
    ) -> Result<EntryPage, DrawersError> {
        // No body capability: the request's own envelope credential is the grant, as CreateDrawer.
        let caller = self.caller(context, metadata, None).await?;
        // Reviewing what was removed is a curator's job, so a reading grant doesn't cover it.
        caller.names(
            params.drawer,
            if params.removed {
                DrawerAccess::Write
            } else {
                DrawerAccess::Read
            },
        )?;
        let drawer = params.drawer;
        self.drawers
            .list_entries(&caller.authority, params)
            .await
            .map_err(|error| host_error(error, Some(drawer)))
    }

    async fn add_entry(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: AddEntry,
    ) -> Result<Added, DrawersError> {
        let caller = self.caller(context, metadata, None).await?;
        caller.names(params.drawer, DrawerAccess::Write)?;
        if let Share::Grant(share) = &params.share {
            // The grant is signed by the node's own identity in `from`, which may reach more than
            // this caller does. The caller's own grant there has to cover what it gives away.
            caller.names(
                share.from,
                match share.level {
                    Level::Read => DrawerAccess::Read,
                    Level::Edit => DrawerAccess::Write,
                },
            )?;
            if let Item::Drawer(child) = &params.item {
                self.require_shareable(child.drawer).await?;
            }
        }
        let drawer = params.drawer;
        crate::keyline_drawers::host::entries::add_entry(
            &self.drawers,
            caller.actor,
            caller.origin,
            &caller.authority,
            params,
        )
        .await
        .map_err(|error| host_error(error, Some(drawer)))
    }

    async fn remove_entry(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: RemoveEntry,
    ) -> Result<Removed, DrawersError> {
        let caller = self.caller(context, metadata, None).await?;
        caller.names(params.drawer, DrawerAccess::Write)?;
        let drawer = params.drawer;
        crate::keyline_drawers::host::entries::remove_entry(
            &self.drawers,
            caller.actor,
            caller.origin,
            params,
        )
        .await
        .map_err(|error| host_error(error, Some(drawer)))
    }

    async fn prepare_admission(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: PrepareAdmission,
    ) -> Result<PreparedAdmission, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.names(params.drawer.drawer, DrawerAccess::Write)?;
        let admission = self
            .drawers
            .prepare_admission(params.drawer.clone())
            .await
            .map_err(|error| host_error(error, Some(params.drawer.drawer)))?;
        let text = |bytes: &[u8]| data_encoding::BASE32_NOPAD.encode(bytes).to_lowercase();
        Ok(PreparedAdmission {
            group: admission.group,
            card: text(&admission.card.to_bytes()),
            proof: admission.proof.iter().map(|event| text(event)).collect(),
        })
    }

    async fn dismiss(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: DismissDrawer,
    ) -> Result<(), DrawersError> {
        let caller = self
            .caller(context, metadata, params.capability.into())
            .await?;
        caller.names(params.drawer, DrawerAccess::Write)?;
        self.drawers
            .dismiss(params.drawer)
            .await
            .map_err(|error| host_error(error, None))
    }

    async fn put_doc(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: PutDoc,
    ) -> Result<AddedDoc, DrawersError> {
        let caller = self
            .caller(context, metadata, params.capability.into())
            .await?;
        caller.names(params.request.drawer, DrawerAccess::Write)?;
        let drawer = params.request.drawer;
        self.drawers
            .add_doc(params.request)
            .await
            .map_err(|error| host_error(error, Some(drawer)))
    }

    async fn require_shareable(&self, drawer: DrawerId) -> Result<(), DrawersError> {
        self.drawers
            .realms()
            .require_shareable(drawer)
            .await
            .map_err(|error| host_error(error.into(), Some(drawer)))
    }

    async fn change_members(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ChangeMembers,
    ) -> Result<(), DrawersError> {
        let caller = self
            .caller(context, metadata, params.capability.into())
            .await?;
        caller.names(params.drawer, DrawerAccess::Admin)?;
        let mut open = self
            .drawers
            .open_drawer(params.drawer)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))?;
        match &params.change {
            MemberChange::RemoveMember { .. }
            | MemberChange::RemoveCurator { .. }
            | MemberChange::RemoveMemberManager { .. }
            | MemberChange::RemoveRelay { .. } => {}
            MemberChange::AddMember { .. }
            | MemberChange::InviteProvisionally { .. }
            | MemberChange::SetRole { .. }
            | MemberChange::AddCurator { .. }
            | MemberChange::AddMemberManager { .. }
            | MemberChange::AddRelay { .. } => self.require_shareable(params.drawer).await?,
        }
        let outcome = match params.change {
            MemberChange::AddMember { who, level } => {
                open.add_member(individual_key(who)?, level).await
            }
            MemberChange::InviteProvisionally { who, level } => {
                open.invite_provisionally(individual_key(who)?, level).await
            }
            MemberChange::RemoveMember { who } => open.remove_member(individual_key(who)?).await,
            MemberChange::SetRole { who, role } => open.set_role(individual_key(who)?, role).await,
            MemberChange::AddCurator { who } => open.add_curator(individual_key(who)?).await,
            MemberChange::RemoveCurator { who } => open.remove_curator(individual_key(who)?).await,
            MemberChange::AddMemberManager { who } => {
                open.add_member_manager(individual_key(who)?).await
            }
            MemberChange::RemoveMemberManager { who } => {
                open.rotate(individual_key(who)?)
                    .await
                    .map_err(|error| host_error(error.into(), Some(params.drawer)))?;
                return self
                    .drawers
                    .listing()
                    .track(&open)
                    .await
                    .map_err(|error| host_error(error.into(), Some(params.drawer)));
            }
            MemberChange::AddRelay { who } => open.add_relay(individual_key(who)?).await,
            MemberChange::RemoveRelay { who } => open.remove_relay(individual_key(who)?).await,
        };
        outcome.map_err(|error| host_error(error.into(), Some(params.drawer)))
    }

    async fn change_links(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ChangeLinks,
    ) -> Result<(), DrawersError> {
        let caller = self
            .caller(context, metadata, params.capability.into())
            .await?;
        caller.names(params.drawer, DrawerAccess::Admin)?;
        let mut open = self
            .drawers
            .open_drawer(params.drawer)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))?;
        let outcome = match params.change {
            LinkChange::EnableManagedLinks => open.add_links_role().await,
            LinkChange::Include {
                parent,
                level,
                mode,
            } => {
                caller.names(parent, DrawerAccess::Read)?;
                self.require_shareable(params.drawer).await?;
                open.include(parent, level, mode == LinkMode::Managed).await
            }
            LinkChange::Cut { parent, mode } => open.cut(parent, mode == LinkMode::Managed).await,
        };
        outcome.map_err(|error| host_error(error.into(), Some(params.drawer)))
    }

    async fn add_inventory(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: AddInventory,
    ) -> Result<AddedInventory, DrawersError> {
        let caller = self
            .caller(context, metadata, params.capability.into())
            .await?;
        caller.names(params.drawer, DrawerAccess::Admin)?;
        let mut open = self
            .drawers
            .open_drawer(params.drawer)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))?;
        let doc = open
            .add_inventory(&params.name)
            .await
            .map_err(|error| host_error(error.into(), Some(params.drawer)))?;
        self.drawers
            .listing()
            .track(&open)
            .await
            .map_err(|error| host_error(error.into(), Some(params.drawer)))?;
        Ok(AddedInventory { doc })
    }

    async fn change_listing(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ChangeListing,
    ) -> Result<(), DrawersError> {
        let caller = self
            .caller(context, metadata, params.capability.into())
            .await?;
        caller.names(params.drawer, DrawerAccess::Admin)?;
        let open = self
            .drawers
            .open_drawer(params.drawer)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))?;
        let outcome = match &params.change {
            ListingChange::Delist { doc } => open.delist(document(doc)?).await,
            ListingChange::DismissLapsed { doc } => {
                return self
                    .drawers
                    .dismiss_entry(params.drawer, doc)
                    .await
                    .map_err(|error| host_error(error, Some(params.drawer)));
            }
        };
        outcome.map_err(|error| host_error(error.into(), Some(params.drawer)))
    }

    async fn change_text(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ChangeText,
    ) -> Result<(), DrawersError> {
        let caller = self
            .caller(context, metadata, params.capability.into())
            .await?;
        caller.names(params.drawer, DrawerAccess::Admin)?;
        let change = DrawerText {
            title: params.title,
            description: params.description,
        };
        self.drawers
            .change_text(params.drawer, change, params.sensitive)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))
    }

    async fn issue_invite(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: IssueInvite,
    ) -> Result<IssuedInvite, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.names(params.drawer, DrawerAccess::Admin)?;
        let drawer = params.drawer;
        self.drawers
            .issue_invite(params)
            .await
            .map_err(|error| host_error(error, Some(drawer)))
    }

    async fn list_invites(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ListInvites,
    ) -> Result<DrawerInvites, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.names(params.drawer, DrawerAccess::Admin)?;
        self.drawers
            .list_invites(params.drawer)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))
    }

    async fn manage_invite(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ManageInvite,
    ) -> Result<(), DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.names(params.drawer, DrawerAccess::Admin)?;
        self.drawers
            .manage_invite(params.drawer, params.action)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))
    }

    async fn open_invite(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: OpenInvite,
    ) -> Result<OpenedInvite, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.may_create()?;
        self.drawers
            .open_invite(&params.invite_link)
            .await
            .map_err(|error| host_error(error, None))
    }

    async fn submit_invite_bid(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: SubmitInviteBid,
    ) -> Result<SubmittedInviteBid, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.may_create()?;
        if params.present_profile {
            caller.speaks_for_the_person()?;
        }
        self.drawers
            .submit_invite_bid(params)
            .await
            .map_err(|error| host_error(error, None))
    }

    async fn list_submitted_bids(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ListSubmittedBids,
    ) -> Result<SubmittedBids, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.speaks_for_the_person()?;
        let bids = self
            .drawers
            .submitted_bids()
            .await
            .map_err(|error| host_error(error, None))?;
        Ok(SubmittedBids { bids })
    }

    async fn describe_profile(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: DescribeProfile,
    ) -> Result<DescribedProfile, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.speaks_for_the_person()?;
        let profile = self
            .drawers
            .own_profile()
            .await
            .map_err(|error| host_error(error, None))?;
        Ok(DescribedProfile { profile })
    }

    async fn change_profile(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ChangeProfile,
    ) -> Result<OwnProfile, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.speaks_for_the_person()?;
        let change = DrawerText {
            title: params.display_name,
            description: params.description,
        };
        self.drawers
            .change_own_profile(change)
            .await
            .map_err(|error| host_error(error, None))
    }

    async fn fetch_profile(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: FetchProfile,
    ) -> Result<FetchedProfile, DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.names(params.drawer, DrawerAccess::Admin)?;
        let outcome = self
            .drawers
            .fetch_profile(params.drawer, params.proxy)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))?;
        Ok(FetchedProfile { outcome })
    }

    async fn present_profile(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: PresentProfile,
    ) -> Result<(), DrawersError> {
        let caller = self.caller(context, metadata, params.capability).await?;
        caller.names(params.drawer, DrawerAccess::Admin)?;
        caller.speaks_for_the_person()?;
        self.drawers
            .present_profile(params.drawer, params.present)
            .await
            .map_err(|error| host_error(error, Some(params.drawer)))
    }
}

macro_rules! handle {
    ($($request:ident => $reply:ty, $method:ident;)*) => {$(
        impl Handler<$request> for DrawersService {
            async fn call(
                &self,
                request: Envelope<$request>,
            ) -> Result<ResponseEnvelope<$reply>, DrawersError> {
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
    CreateDrawer => DrawerHandle, create;
    DefaultDrawer => DrawerHandle, default_drawer;
    ListDrawers => DrawerViews, list;
    DescribeDrawer => DrawerMetadata, describe;
    ListMembers => DrawerMembers, list_members;
    ListEntries => EntryPage, list_entries;
    AddEntry => Added, add_entry;
    RemoveEntry => Removed, remove_entry;
    PrepareAdmission => PreparedAdmission, prepare_admission;
    DismissDrawer => (), dismiss;
    PutDoc => AddedDoc, put_doc;
    ChangeMembers => (), change_members;
    ChangeLinks => (), change_links;
    ChangeListing => (), change_listing;
    ChangeText => (), change_text;
    AddInventory => AddedInventory, add_inventory;
    IssueInvite => IssuedInvite, issue_invite;
    ListInvites => DrawerInvites, list_invites;
    ManageInvite => (), manage_invite;
    OpenInvite => OpenedInvite, open_invite;
    SubmitInviteBid => SubmittedInviteBid, submit_invite_bid;
    ListSubmittedBids => SubmittedBids, list_submitted_bids;
    DescribeProfile => DescribedProfile, describe_profile;
    ChangeProfile => OwnProfile, change_profile;
    FetchProfile => FetchedProfile, fetch_profile;
    PresentProfile => (), present_profile;
}

service_utils_rs::bind_service_protocol! {
    pub struct DrawersBinding for DrawersProtocol => DrawersMessage {
        unary {
            MintHostCapability(MintHostCapability),
            CreateDrawer(CreateDrawer),
            DefaultDrawer(DefaultDrawer),
            ListDrawers(ListDrawers),
            DescribeDrawer(DescribeDrawer),
            ListMembers(ListMembers),
            ListEntries(ListEntries),
            AddEntry(AddEntry),
            RemoveEntry(RemoveEntry),
            PrepareAdmission(PrepareAdmission),
            DismissDrawer(DismissDrawer),
            PutDoc(PutDoc),
            ChangeMembers(ChangeMembers),
            ChangeLinks(ChangeLinks),
            ChangeListing(ChangeListing),
            ChangeText(ChangeText),
            AddInventory(AddInventory),
            IssueInvite(IssueInvite),
            ListInvites(ListInvites),
            ManageInvite(ManageInvite),
            OpenInvite(OpenInvite),
            SubmitInviteBid(SubmitInviteBid),
            ListSubmittedBids(ListSubmittedBids),
            DescribeProfile(DescribeProfile),
            ChangeProfile(ChangeProfile),
            FetchProfile(FetchProfile),
            PresentProfile(PresentProfile)
        }
        stream {}
    }
}

/// Boot the service on the node's database and host the handlers.
pub async fn boot_host(config: DrawersConfig) -> Result<(Drawers, StopToken), HostError> {
    let capabilities = DomainCapabilities::new(
        config.authority,
        config.namespace,
        "DrawersService/scope/v1/",
    );
    let drawers = Arc::new(
        KeylineDrawers::open(
            &config.hive,
            config.db,
            config.index,
            config.secrets,
            &config.node,
            config.invite_net,
        )
        .await?,
    );
    // Dropping a stop token stops nothing, and the retirement task holds the authority (and so the
    // node's database) until it is told to. It starts only once nothing here can fail.
    let namespace_stop = capabilities.stop_token();
    let service = Arc::new(DrawersService {
        drawers: Arc::clone(&drawers),
        capabilities,
    });
    let (host, host_stop) = Host::new(service);
    let client = Client::new(Transport::direct(
        DrawersBinding::new(Arc::clone(&host)),
        service_utils_rs::CallOrigin::LocalNode,
    ));
    Ok((
        Drawers {
            host,
            client,
            drawers,
        },
        host_stop.then(namespace_stop),
    ))
}
