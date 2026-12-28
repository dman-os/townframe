//! How a nodule host tells a refusal of "nobody has said yes yet" from one of "the rules forbid
//! it" (ADR 049 §4.3). Dispatch alone cannot: it sees a method outside the handle, and only the
//! runtime knows the routine's `uses` and the grants.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::RwLock;

use async_trait::async_trait;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::drawer::DrawerId;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::PermbindNet;
use big_cartridges_core::config::NetTarget;
use big_dispatch_core::DispatchError;
use big_nodule_core::protocol::NodulesError;
use method_core::ContextError;
use service_core_rs::RequestContext;

use crate::egress::NetPlatform;
use crate::egress::NetProfile;

/// Why a `#net` request is not authorized (ADR 049 §4.3). The last two are answers no grant could
/// change, and the first is the one a person can still change by answering a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NetRefusal {
    /// Declared but not granted: the cartridge's `MissingAuthority`, carrying the request already
    /// filed for the permbind (nothing files one here: only the routine decides to ask).
    MissingAuthority(DispatchError),
    /// The routine takes no `#net` permbind matching the request.
    Denied,
    /// The only permbinds matching the request state `browser: false`, and this node performs
    /// `#net` requests through the page's `fetch` alone.
    Unperformable,
}

/// What one routine's `uses` leave to be refused for want of a grant someone may still give.
#[derive(Debug, Clone, Default)]
pub struct RoutineUses {
    /// The methods its method permbinds declare that the cartridge's grants do not cover,
    /// and the permbind of each. A method absent here was never declared (or is granted,
    /// in which case dispatch did not refuse it for want of the handle).
    pub ungranted: BTreeMap<String, String>,
    /// Every `#net` permbind it takes.
    pub nets: Vec<NetUse>,
}

/// One `#net` permbind a routine takes, and whether the cartridge holds a matching `grant/net`.
#[derive(Debug, Clone)]
pub struct NetUse {
    pub binding: String,
    pub permbind: PermbindNet,
    pub target: NetTarget,
    pub granted: bool,
}

/// The nodule service as a [`MissingAuthorityLookup`] reaches it: the one place that knows the
/// grant requests filed this boot and takes a drawer a routine created. The nodule service
/// implements it, so an executor holds a lookup without depending on the service.
#[async_trait]
pub trait AuthorityHost: Send + Sync {
    /// The id of the pending grant request filed for `permbind` of `cartridge_id`, if any
    /// (nothing files one here: only the routine decides to ask).
    fn pending_request(&self, cartridge_id: &CartridgeId, permbind: &str) -> Option<String>;

    /// Takes a report that a routine of `cartridge_id` created `drawer`; see
    /// [`MissingAuthorityLookup::drawer_created`].
    async fn drawer_created(
        &self,
        context: &RequestContext,
        cartridge_id: &CartridgeId,
        drawer: DrawerId,
    ) -> Result<bool, NodulesError>;
}

/// Tells a refusal of "nobody has said yes yet" from one of "the rules forbid it" for one
/// cartridge.
///
/// The state actor rewrites [`Self::set`] at each reconcile, so every clone, which an executor
/// keeps for the cartridge's life, sees the routines' current handles.
#[derive(Clone)]
pub struct MissingAuthorityLookup {
    cartridge_id: CartridgeId,
    host: Arc<dyn AuthorityHost>,
    /// Per routine, by the dispatch handle it was delivered: what its `uses` leave refused for
    /// want of a grant, as of the last reconcile.
    routines: Arc<RwLock<HashMap<CapId, RoutineUses>>>,
}

impl MissingAuthorityLookup {
    /// A lookup for `cartridge_id` that knows no routine yet.
    pub fn new(cartridge_id: CartridgeId, host: Arc<dyn AuthorityHost>) -> Self {
        Self {
            cartridge_id,
            host,
            routines: Arc::default(),
        }
    }

    pub fn set(&self, routines: HashMap<CapId, RoutineUses>) {
        *self.routines.write().expect("routine uses lock") = routines;
    }

    /// Reports that the routine holding the dispatch handle `capability` created `drawer` through
    /// its own call, which the acting individual therefore owns (ADR 073). Answers once the
    /// runtime has written the cartridge's grant datum for it at Admin, the level of an owner,
    /// and re-minted the cartridge's handles to include it, so the routine's next invocation
    /// reaches the drawer. `Ok(false)` when the service has shut down.
    pub async fn drawer_created(
        &self,
        context: &RequestContext,
        drawer: DrawerId,
    ) -> Result<bool, NodulesError> {
        self.host
            .drawer_created(context, &self.cartridge_id, drawer)
            .await
    }

    fn missing(&self, permbind: String) -> DispatchError {
        DispatchError::Context(ContextError::MissingAuthority {
            cartridge: self.cartridge_id.to_string(),
            request: self.host.pending_request(&self.cartridge_id, &permbind),
            permbind,
        })
    }

    /// Whether the routine holding the dispatch handle `capability` may send a `method` request
    /// to `host` on `port` (the URL's own or its scheme's default) on a node whose `#net` client
    /// is `platform`: its `uses` take a `#net` permbind naming that host and port (or the host on
    /// every port) and allowing the verb, and the cartridge holds a matching `grant/net`. The one
    /// check every executor puts a guest's non-dispatch request through.
    ///
    /// `Ok` carries the profile the request is held to, from the permbind that allows it. A
    /// routine that takes both a browser-workable and a native permbind for the same host and
    /// verb is allowed by the native one: it declared both, and a node that can perform either
    /// performs what it declared. On a [`NetPlatform::Browser`] node a native permbind is not a
    /// way out at all, granted or not: the request is answered as if the routine took only its
    /// browser-workable permbinds, and [`NetRefusal::Unperformable`] when it takes none that
    /// match, so that a grant nobody could give here is never asked for.
    pub fn authorize_net(
        &self,
        platform: NetPlatform,
        capability: CapId,
        method: &str,
        host: &str,
        port: u16,
    ) -> Result<NetProfile, NetRefusal> {
        let routines = self.routines.read().expect("routine uses lock");
        let mut browser_granted = false;
        let mut native_matches = false;
        let mut ungranted = None;
        for net in routines
            .get(&capability)
            .into_iter()
            .flat_map(|uses| &uses.nets)
        {
            if !net.target.reaches(host, port) || !net.permbind.allows_method(method) {
                continue;
            }
            if !net.permbind.browser && platform == NetPlatform::Browser {
                native_matches = true;
            } else if net.granted {
                if !net.permbind.browser {
                    return Ok(NetProfile::Native);
                }
                browser_granted = true;
            } else {
                ungranted.get_or_insert(&net.binding);
            }
        }
        if browser_granted {
            return Ok(NetProfile::Browser);
        }
        Err(match ungranted {
            Some(binding) => NetRefusal::MissingAuthority(self.missing(binding.clone())),
            None if native_matches => NetRefusal::Unperformable,
            None => NetRefusal::Denied,
        })
    }

    /// `error`, as the routine holding the dispatch handle `capability` should see it for a call
    /// of `operation`: a [`DispatchError::Denied`] for a declared but ungranted method becomes
    /// the cartridge's `MissingAuthority`, carrying the request already filed for its permbind
    /// (nothing files one here: only the routine decides to ask). Any other refusal is returned
    /// as it was.
    pub fn refine(
        &self,
        capability: CapId,
        operation: &str,
        error: DispatchError,
    ) -> DispatchError {
        if error != DispatchError::Denied {
            return error;
        }
        let Some(permbind) = self
            .routines
            .read()
            .expect("routine uses lock")
            .get(&capability)
            .and_then(|uses| uses.ungranted.get(operation))
            .cloned()
        else {
            return error;
        };
        self.missing(permbind)
    }
}

#[cfg(feature = "test-support")]
impl MissingAuthorityLookup {
    /// A lookup attached to no service: it knows no routine, so every refusal stays a denial, and
    /// a drawer report finds no service to take it. For tests of an executor outside the nodule
    /// service, which cannot reach the state actor that normally makes one.
    pub fn detached(cartridge_id: CartridgeId) -> Self {
        struct Detached;
        #[async_trait]
        impl AuthorityHost for Detached {
            fn pending_request(&self, _: &CartridgeId, _: &str) -> Option<String> {
                None
            }
            async fn drawer_created(
                &self,
                _: &RequestContext,
                _: &CartridgeId,
                _: DrawerId,
            ) -> Result<bool, NodulesError> {
                Ok(false)
            }
        }
        Self::new(cartridge_id, Arc::new(Detached))
    }
}
