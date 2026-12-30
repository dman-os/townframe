use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;

use big_cabinet_core::authority::Actor;
use big_cabinet_core::authority::AuthorityProtocol;
use big_cabinet_core::authority::AuthorityServiceError;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Capability;
use big_cabinet_core::authority::CapabilityStatus;
use big_cabinet_core::authority::InspectCapability;
use big_cabinet_core::authority::MintCapability;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::authority::ObserveCapability;
use big_cabinet_core::authority::ResolveActor;
use big_cabinet_core::authority::ResolveAuthority;
use big_cabinet_core::authority::RetractCapability;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::dmeta::Uuid7;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use service_client_core_rs::transport::Client;
use service_utils_rs::ClientError;
use service_utils_rs::HttpMetadata;
use service_utils_rs::RequestContext;
use service_utils_rs::StopToken;

use crate::authority::DomainAuthority;

type Error = ClientError<AuthorityServiceError>;

/// Who presents a call whose credential is not one of this domain's handles.
pub enum Presenter {
    /// The operator, presenting its root capability.
    Operator,
    /// An actor holding a handle bound to it, which for a call through dispatch is a nodule's
    /// actor presenting the handle dispatch minted for it.
    Actor(Uuid7),
}

/// Whether the cartridge `actor` runs for holds a privileged grant of exactly `method` from the
/// node itself (a boot grant, never one written to a config document). The nodule service
/// answers it, because it holds the grants and knows which actor runs which cartridge.
pub trait PrivilegedGrants: Send + Sync {
    fn holds<'a>(&'a self, actor: Uuid7, method: &'a str) -> futures::future::BoxFuture<'a, bool>;
}

/// The nodule service's [`PrivilegedGrants`], bound after it boots, for a service that boots
/// before it (the cartridges registry the nodule service installs from) and so cannot hold it.
/// Held weakly: the nodule service stops first and owns its own lifetime.
#[derive(Clone, Default)]
pub struct GrantedMethods(Arc<Mutex<Option<Weak<dyn PrivilegedGrants>>>>);

impl GrantedMethods {
    /// Binds the nodule service, replacing an earlier one: a service restarted in place (a test's
    /// reboot of it) binds again.
    pub fn bind(&self, holder: Weak<dyn PrivilegedGrants>) {
        *self.0.lock().expect("the grants binding lock") = Some(holder);
    }

    async fn holds(&self, actor: Uuid7, method: &str) -> bool {
        let holder = self
            .0
            .lock()
            .expect("the grants binding lock")
            .as_ref()
            .and_then(Weak::upgrade);
        match holder {
            Some(holder) => holder.holds(actor, method).await,
            // Before the nodule service is up, or after it stopped, nobody holds a grant.
            None => false,
        }
    }
}

/// The object a domain capability carries. Who the handle is bound to is not part of it: that
/// is the capability's `subject`, which the authority records and enforces.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BoundScope<S> {
    scope: S,
    originating_actor: Option<Uuid7>,
}

pub struct Invocation<S> {
    pub authority: DomainAuthority<S>,
    /// The handle that decided this call's scope and rights (`Authorization::authority`): what a
    /// mint derives from.
    pub handle: CapId,
    /// The handle the call signs through (`Authorization::signer`, `SignDatumClaim { via }`), so
    /// the call's authority to sign is exactly that handle's.
    pub via: CapId,
    /// The public identity of the signing handle's subject, the actor `via` signs as. On a path
    /// that resolves an [`Authorization`] ([`DomainCapabilities::source`]) it is also the
    /// presenter: the actor holding the credential, which a scoped handle must be bound to.
    pub signer: Actor,
    pub rights: Rights,
    pub originating_actor: Option<Uuid7>,
}

#[derive(Clone)]
pub struct DomainCapabilities {
    authority: Client<AuthorityProtocol>,
    namespace: Namespace,
    prefix: &'static str,
}

impl DomainCapabilities {
    pub fn new(
        authority: Client<AuthorityProtocol>,
        namespace: Namespace,
        prefix: &'static str,
    ) -> Self {
        Self {
            authority,
            namespace,
            prefix,
        }
    }

    pub fn stop_token(&self) -> StopToken {
        let (stop, tasks) = StopToken::new();
        let cancellation = tasks.clone();
        let authority = self.authority.clone();
        let capability = self.namespace.capability;
        tasks
            .spawn(async move {
                cancellation.cancelled().await;
                match authority
                    .call(
                        RequestContext::root(),
                        RetractCapability {
                            via: capability,
                            capability,
                        },
                    )
                    .await
                {
                    Ok(()) | Err(ClientError::Method(AuthorityServiceError::InvalidCapability)) => {
                    }
                    Err(error) => panic!("failed to retire domain namespace: {error}"),
                }
            })
            .expect("domain retirement task starts before shutdown");
        stop
    }

    /// What a handle this domain minted says, without resolving anyone: its scope and the
    /// actor it is bound to.
    fn bound<S: DeserializeOwned>(
        &self,
        cap: &Capability,
    ) -> Result<(BoundScope<S>, Uuid7), Error> {
        if cap.issuer_id != self.namespace.namespace_id || !cap.rights.contains(Rights::USE) {
            return Err(ClientError::Method(AuthorityServiceError::Unauthorized));
        }
        let object = cap
            .object
            .strip_prefix(self.prefix)
            .ok_or(ClientError::Method(AuthorityServiceError::Unauthorized))?;
        let bound: BoundScope<S> = serde_json::from_str(object)
            .map_err(|_| ClientError::Method(AuthorityServiceError::Unauthorized))?;
        let subject = cap.subject.ok_or(ClientError::Method(
            AuthorityServiceError::UnrecognizedActor,
        ))?;
        Ok((bound, subject))
    }

    /// The public identity `signing` signs as. The handle must be bound to an actor and carry
    /// `USE`, as `SignDatumClaim` will require when the signature is made. `known` is an actor
    /// the caller already resolved, reused when it is the subject.
    async fn signing_actor(
        &self,
        context: &RequestContext,
        signing: &Capability,
        known: Option<&Actor>,
    ) -> Result<Actor, Error> {
        let subject = signing.subject.ok_or(ClientError::Method(
            AuthorityServiceError::UnrecognizedActor,
        ))?;
        if !signing.rights.contains(Rights::USE) {
            return Err(ClientError::Method(AuthorityServiceError::Unauthorized));
        }
        match known {
            Some(actor) if actor.actor_id == subject => Ok(actor.clone()),
            _ => {
                self.authority
                    .call(context.child(), ResolveActor { actor_id: subject })
                    .await
            }
        }
    }

    async fn inspect(
        &self,
        context: &RequestContext,
        capability: CapId,
    ) -> Result<Capability, Error> {
        self.authority
            .call(context.child(), InspectCapability { capability })
            .await
    }

    /// A resource handle this domain minted, carried in a request body, resolved for the call
    /// whose HTTP `metadata` it arrived with. The handle decides scope and rights; who may
    /// present it is decided by the credential the transport attached (ADR 037 §1, §2):
    ///
    /// - No credential: an in-process built-in service presenting a handle it holds itself
    ///   (ADR 037's "in-process built-in service: its own actor"). The handle signs as the actor
    ///   it is bound to. Every external channel reaches a service through dispatch, which always
    ///   attaches the caller's credential, so an outside caller cannot take this branch.
    /// - A credential whose `authority` is this very handle: a service signing on behalf of its
    ///   caller through a handle it minted for that call. The call signs through the credential's
    ///   `signer`, exactly as wide as the handle the caller presented.
    /// - Any other credential (dispatch forwards its caller's): the presenter is the actor the
    ///   credential's `signer` is bound to, and a handle bound to anyone else is `Unauthorized`.
    ///   A leaked handle id is a dead number under another actor's signer.
    ///
    /// A header that is present but unparseable is never read as "no credential".
    pub async fn resolve<S: DeserializeOwned>(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        capability: CapId,
    ) -> Result<Invocation<S>, Error> {
        let credential = match metadata.authorization {
            None => None,
            Some(_) => Some(
                Authorization::from_metadata(metadata)
                    .map_err(|_| ClientError::Method(AuthorityServiceError::Unauthorized))?,
            ),
        };
        if let Some(authorization) = credential
            && authorization.authority == capability
        {
            return self.on_behalf(context, authorization).await;
        }
        let cap = self.inspect(context, capability).await?;
        let (bound, subject) = self.bound(&cap)?;
        if let Some(credential) = credential {
            let presenter = self.inspect(context, credential.signer).await?;
            if !presenter.rights.contains(Rights::USE) || presenter.subject != Some(subject) {
                tracing::info!(
                    target: "instr",
                    ?capability,
                    signer_cap = ?credential.signer,
                    presenter_subject = ?presenter.subject,
                    handle_subject = ?subject,
                    presenter_rights = ?presenter.rights,
                    "INSTR domain resolve: holder check refused the presenter"
                ); // INSTR
                return Err(ClientError::Method(AuthorityServiceError::Unauthorized));
            }
        }
        Ok(Invocation {
            authority: DomainAuthority::Scoped(bound.scope),
            handle: capability,
            via: capability,
            signer: self.signing_actor(context, &cap, None).await?,
            rights: cap.rights,
            originating_actor: bound.originating_actor,
        })
    }

    /// The service supplies the grant and has already authenticated the separate signer.
    /// Never select this from ordinary datum request metadata.
    pub(crate) async fn on_behalf<S: DeserializeOwned>(
        &self,
        context: &RequestContext,
        authorization: Authorization,
    ) -> Result<Invocation<S>, Error> {
        let cap = self.inspect(context, authorization.authority).await?;
        let (bound, _) = self.bound(&cap)?;
        let signing = self.inspect(context, authorization.signer).await?;
        Ok(Invocation {
            authority: DomainAuthority::Scoped(bound.scope),
            handle: authorization.authority,
            via: authorization.signer,
            signer: self.signing_actor(context, &signing, None).await?,
            rights: cap.rights,
            originating_actor: bound.originating_actor,
        })
    }

    /// Resolve an [`Authorization`]: `authority` decides the scope and rights, and `signer` is
    /// the handle the call signs through. The signer must be live, carry `USE` and be bound to
    /// an actor; naming a handle there is how a service acts for an authenticated caller without
    /// any introduction, since signing is exactly as wide as the handle the caller presented.
    ///
    /// A scoped handle is its holder's: it was minted bound to one actor (its `subject`) and only
    /// that actor may present it. The presenter is the actor the `signer` handle is bound to, so a
    /// scoped `authority` whose subject is anyone else is `Unauthorized`, and a leaked handle id
    /// is a dead number under another actor's signer. An identity `authority` is nobody's handle
    /// (it may be presented under a descendant's signer), so it is not checked here.
    pub async fn source<S: DeserializeOwned>(
        &self,
        context: &RequestContext,
        authorization: Authorization,
    ) -> Result<Invocation<S>, Error> {
        let resolved = self
            .authority
            .call(
                context.child(),
                ResolveAuthority {
                    capability: authorization.authority,
                },
            )
            .await?;
        let is_operator_root = resolved.is_operator_root();
        tracing::info!(
            target: "instr",
            authority = ?authorization.authority,
            signer_cap = ?authorization.signer,
            is_operator_root,
            resolved_actor = ?resolved.actor.as_ref().map(|actor| actor.actor_id),
            resolved_subject = ?resolved.capability.subject,
            "INSTR domain source resolved authority"
        ); // INSTR
        let signing = if authorization.signer == authorization.authority {
            resolved.capability.clone()
        } else {
            self.inspect(context, authorization.signer).await?
        };
        let signer = self
            .signing_actor(context, &signing, resolved.actor.as_ref())
            .await?;
        match resolved.actor {
            Some(actor) => Ok(Invocation {
                authority: if is_operator_root {
                    DomainAuthority::Operator
                } else {
                    DomainAuthority::Identity(actor.actor_id)
                },
                handle: authorization.authority,
                via: authorization.signer,
                originating_actor: Some(actor.actor_id),
                signer,
                rights: resolved.capability.rights,
            }),
            None => {
                let (bound, bound_subject) =
                    self.bound(&resolved.capability).inspect_err(|error| {
                        tracing::info!(
                            target: "instr",
                            authority = ?authorization.authority,
                            ?error,
                            issuer = ?resolved.capability.issuer_id,
                            object = %resolved.capability.object,
                            rights = ?resolved.capability.rights,
                            "INSTR domain source: capability is not a handle of this domain"
                        ); // INSTR
                    })?;
                if bound_subject != signer.actor_id {
                    tracing::info!(
                        target: "instr",
                        authority = ?authorization.authority,
                        signer_cap = ?authorization.signer,
                        ?bound_subject,
                        signer_actor = ?signer.actor_id,
                        "INSTR domain source: scoped handle presented under another actor's signer"
                    ); // INSTR
                    return Err(ClientError::Method(AuthorityServiceError::Unauthorized));
                }
                Ok(Invocation {
                    authority: DomainAuthority::Scoped(bound.scope),
                    handle: authorization.authority,
                    via: authorization.signer,
                    signer,
                    rights: resolved.capability.rights,
                    originating_actor: bound.originating_actor,
                })
            }
        }
    }

    /// The caller of a mint: the body `capability` when the request names one, else the request's
    /// `Authorization` credential.
    ///
    /// A body capability is either a scoped handle bound to the presenter or an actor's
    /// identity capability, which mints as that actor
    /// (`DomainAuthority::Identity`) and so proves what the actor itself stands on. An identity
    /// capability is nobody's handle in the way a scoped one is (`source` lets a descendant's signer
    /// present one), so here the presenter must be the identity's own actor, exactly as for a
    /// scoped handle: without that check, a leaked identity id would let any actor mint with
    /// the standing of the actor it names (`micros` holds the standing of every drawer granted to
    /// a micro's cartridge).
    pub async fn minter<S: DeserializeOwned>(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        capability: Option<CapId>,
    ) -> Result<Invocation<S>, Error> {
        let credential = Authorization::from_metadata(metadata)
            .map_err(|error| ClientError::Method(AuthorityServiceError::Context(error)))?;
        let Some(capability) = capability else {
            return self.source(context, credential).await;
        };
        // The parent is an operand, never permission to sign on behalf of its holder.
        // `source` checks scoped subjects even when the two authority IDs are equal.
        let caller = self
            .source(
                context,
                Authorization {
                    authority: capability,
                    signer: credential.signer,
                },
            )
            .await?;
        match caller.authority {
            DomainAuthority::Scoped(_) => Ok(caller),
            DomainAuthority::Identity(actor) if actor == caller.signer.actor_id => Ok(caller),
            DomainAuthority::Operator | DomainAuthority::Identity(_) => {
                Err(ClientError::Method(AuthorityServiceError::Unauthorized))
            }
        }
    }

    /// Who presents `authorization` when it is not one of this domain's handles: the operator,
    /// or the actor a handle (a nodule's dispatch handle, as dispatch forwards it) is bound to,
    /// accepted only when the signer is bound to that same actor (holder binding, ADR 037), the
    /// check dispatch itself ran before admitting the call.
    pub async fn presenter(
        &self,
        context: &RequestContext,
        authorization: Authorization,
    ) -> Result<Presenter, Error> {
        let resolved = self
            .authority
            .call(
                context.child(),
                ResolveAuthority {
                    capability: authorization.authority,
                },
            )
            .await?;
        if resolved.is_operator_root() {
            return Ok(Presenter::Operator);
        }
        let actor = resolved
            .actor
            .map(|actor| actor.actor_id)
            .or(resolved.capability.subject)
            .ok_or(ClientError::Method(AuthorityServiceError::Unauthorized))?;
        let signer = self.inspect(context, authorization.signer).await?;
        if !signer.rights.contains(Rights::USE) || signer.subject != Some(actor) {
            return Err(ClientError::Method(AuthorityServiceError::Unauthorized));
        }
        Ok(Presenter::Actor(actor))
    }

    /// Admits a presenter that is not a handle of this domain to read through the privileged
    /// `method`: the operator, or an actor whose cartridge holds a privileged boot grant of
    /// exactly that method (see [`PrivilegedGrants`]). A privileged method trusts a privileged
    /// grant of itself and no other, and nothing here names a cartridge.
    pub async fn admit_privileged(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        granted: &GrantedMethods,
        method: &str,
    ) -> Result<(), Error> {
        match self.presenter(context, authorization).await? {
            Presenter::Operator => Ok(()),
            Presenter::Actor(actor) if granted.holds(actor, method).await => Ok(()),
            Presenter::Actor(_) => Err(ClientError::Method(AuthorityServiceError::Unauthorized)),
        }
    }

    /// Mint a handle for `scope` from the handle `caller` presented as its authority. The new
    /// handle is bound to `subject`, or to that handle's own subject when it is `None`. Naming
    /// another actor is an introduction, which the authority permits only for a descendant of
    /// the presented handle's subject and only when the handle carries `Rights::DELEGATE`.
    pub async fn mint<S: Serialize>(
        &self,
        context: &RequestContext,
        caller: &Invocation<S>,
        subject: Option<Uuid7>,
        scope: S,
        rights: Rights,
        dependencies: Vec<CapId>,
    ) -> Result<Capability, Error> {
        if !caller.rights.contains(Rights::NARROW) || !rights.is_subset_of(caller.rights) {
            return Err(ClientError::Method(AuthorityServiceError::Escalation));
        }
        let object = format!(
            "{}{}",
            self.prefix,
            serde_json::to_string(&BoundScope {
                scope,
                originating_actor: caller.originating_actor,
            })
            .expect("domain capability data serializes")
        );
        self.authority
            .call(
                context.child(),
                MintCapability {
                    issuer: self.namespace.capability,
                    parent: Some(caller.handle),
                    dependencies,
                    object,
                    rights,
                    subject,
                },
            )
            .await
    }

    /// Resolves when `capability` is no longer live: retracted itself, or under a retracted
    /// ancestor. A handle that is already dead resolves at once, because the authority refuses to
    /// observe it. The authority's change stream ends only with a retraction, so a stream that
    /// ends without one means the authority itself went away, which is an error.
    pub async fn retracted(
        &self,
        context: &RequestContext,
        capability: CapId,
    ) -> Result<(), Error> {
        use futures::StreamExt as _;
        let mut changes = match self
            .authority
            .subscribe(context.child(), ObserveCapability { capability })
            .await
        {
            Ok(changes) => changes,
            Err(ClientError::Method(AuthorityServiceError::InvalidCapability)) => return Ok(()),
            Err(error) => return Err(error),
        };
        while let Some(change) = changes.next().await {
            if change?.status == CapabilityStatus::Retracted {
                return Ok(());
            }
        }
        Err(ClientError::Method(AuthorityServiceError::Storage(
            "the observation of a capability ended without its retraction".to_owned(),
        )))
    }

    /// Retract a handle this domain minted. The handle is its own `via`, so this needs no
    /// more authority than holding it.
    pub async fn retract(&self, context: &RequestContext, capability: CapId) -> Result<(), Error> {
        self.authority
            .call(
                context.child(),
                RetractCapability {
                    via: capability,
                    capability,
                },
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use big_cabinet_core::authority::AttenuateCapability;
    use big_cabinet_core::authority::OpenActor;
    use secret_utils_rs::SecretStore;

    use super::*;
    use crate::authority::Authority;
    use crate::authority::{self};

    /// A domain recognizes the operator by the root capability alone: an actor under the operator
    /// holding every right is an ordinary identity, and a capability derived from the root is
    /// no identity at all, so neither is admitted as the operator.
    #[tokio::test]
    async fn only_the_root_capability_presents_as_the_operator() {
        let sql = sqlite_rs::test_support::db(&[]).unwrap().clone();
        let store = keyring_core::mock::Store::new().unwrap() as Arc<keyring_core::CredentialStore>;
        let secrets = SecretStore::boot_with_store(store).await.unwrap();
        let (authority, stop): (Authority, _) =
            authority::boot(&secrets, "test-node", [7; 32], sql)
                .await
                .unwrap();
        let namespace = authority
            .service
            .open_namespace(Uuid7::new())
            .await
            .unwrap();
        let domain = DomainCapabilities::new(authority.client.clone(), namespace, "test/");
        let context = RequestContext::root();

        let root = domain
            .source::<()>(&context, Authorization::identity(authority.root))
            .await
            .unwrap();
        assert!(matches!(root.authority, DomainAuthority::Operator));
        assert_eq!(
            root.signer.actor_id,
            authority.service.operator_uuid(),
            "the operator signs as its own actor"
        );

        let child = authority
            .client
            .call(
                context.child(),
                OpenActor {
                    parent: authority.root,
                    path: "child".into(),
                    rights: Rights::all(),
                },
            )
            .await
            .unwrap();
        let invocation = domain
            .source::<()>(&context, Authorization::identity(child.capability))
            .await
            .unwrap();
        assert!(
            matches!(
                invocation.authority,
                DomainAuthority::Identity(actor) if actor == child.actor.actor_id
            ),
            "an actor holding every right under the operator is not the operator"
        );

        // The root's own derivative is a capability over the operator object that no domain
        // minted, and not an identity capability: refused rather than read as the operator.
        let derived = authority
            .client
            .call(
                context.child(),
                AttenuateCapability {
                    capability: authority.root,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .unwrap();
        let refused = domain
            .source::<()>(
                &context,
                Authorization {
                    authority: derived.capability_id,
                    signer: authority.root,
                },
            )
            .await;
        assert!(
            matches!(
                refused,
                Err(ClientError::Method(AuthorityServiceError::Unauthorized))
            ),
            "{:?}",
            refused.map(|_| ())
        );
        stop.stop().await;
    }
}
