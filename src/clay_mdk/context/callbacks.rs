use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::rc::Weak;

use clay_collection::Nsid;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::Backend;
use super::Capability;
use super::Context;
use super::Error;
use super::RawHandler;
use super::encode;

/// One dispatch namespace per incarnation, served on its local executor. A queued request
/// carries only its name, so retiring an action before dispatch makes the lookup fail.
#[derive(Default)]
pub(crate) struct Handlers {
    next: Cell<u64>,
    entries: RefCell<BTreeMap<String, RawHandler>>,
}

impl Handlers {
    pub(crate) fn insert(&self, name: &str, handler: RawHandler) {
        assert!(
            self.entries
                .borrow_mut()
                .insert(name.to_owned(), handler)
                .is_none(),
            "call {name:?} published twice"
        );
    }

    pub(crate) fn get(&self, name: &str) -> Option<RawHandler> {
        self.entries.borrow().get(name).cloned()
    }

    #[cfg(feature = "guest")]
    pub(crate) fn clear(&self) {
        // A handler may own a guard that removes another handler as it drops.
        drop(self.entries.take());
    }

    fn allocate(&self) -> String {
        let id = self.next.get();
        self.next
            .set(id.checked_add(1).expect("callback key exhausted"));
        format!("$cb/{id}")
    }
}

enum Lease {
    #[cfg(feature = "in_process")]
    Native(clay_guest_session::capabilities::PublishedCapability),
    #[cfg(feature = "guest")]
    Guest(crate::capability_bank::PublishedCapability),
}

/// Owns a private call publication. Keep this guard in the scope that grants the action.
/// Dropping it revokes all copies, including ones retained by a child after an input change.
#[must_use = "dropping the owner immediately revokes the action"]
pub struct BoundCallback {
    name: String,
    handlers: Weak<Handlers>,
    lease: Lease,
}

impl BoundCallback {
    pub fn capability(&self) -> Result<Capability, Error> {
        Ok(match &self.lease {
            #[cfg(feature = "in_process")]
            Lease::Native(lease) => Capability::in_process(lease.reference()?),
            #[cfg(feature = "guest")]
            Lease::Guest(lease) => Capability::guest(Rc::new(lease.reference()?)),
        })
    }
}

impl Drop for BoundCallback {
    fn drop(&mut self) {
        if let Some(handlers) = self.handlers.upgrade() {
            let retired = handlers.entries.borrow_mut().remove(&self.name);
            drop(retired);
        }
    }
}

pub(super) fn typed<Req, Resp, Handler, Fut>(handler: Handler) -> RawHandler
where
    Req: DeserializeOwned + 'static,
    Resp: Serialize + 'static,
    Handler: Fn(Req) -> Fut + 'static,
    Fut: Future<Output = Result<Resp, Error>> + 'static,
{
    let handler = Rc::new(handler);
    Rc::new(move |request| {
        let handler = Rc::clone(&handler);
        Box::pin(async move {
            let request = ciborium::from_reader::<Req, _>(request.as_slice()).map_err(|error| {
                Error::InvalidValue(format!("request does not decode: {error}"))
            })?;
            Ok(encode(&handler(request).await?))
        })
    })
}

impl Context {
    /// Bind an action without staging a manifest endpoint. A recipient must receive its
    /// capability explicitly; the contract describes the call, it does not route to it.
    pub fn bind_callback<Req, Resp, Handler, Fut>(
        &self,
        contract: Nsid,
        handler: Handler,
    ) -> Result<BoundCallback, Error>
    where
        Req: DeserializeOwned + 'static,
        Resp: Serialize + 'static,
        Handler: Fn(Req) -> Fut + 'static,
        Fut: Future<Output = Result<Resp, Error>> + 'static,
    {
        let (handlers, name, lease) = match &self.0.backend {
            #[cfg(feature = "in_process")]
            Backend::InProcess(activation) => {
                let handlers = activation.handlers()?;
                let name = handlers.allocate();
                let lease = activation.publish_action(&name, contract)?;
                (handlers, name, Lease::Native(lease))
            }
            #[cfg(feature = "guest")]
            Backend::Guest(runtime) => {
                let handlers = Rc::clone(&runtime.calls);
                let name = handlers.allocate();
                let lease = crate::capability_bank::publish_call(&name, contract.as_str())?;
                (handlers, name, Lease::Guest(lease))
            }
        };
        handlers.insert(&name, typed(handler));
        Ok(BoundCallback {
            name,
            handlers: Rc::downgrade(&handlers),
            lease,
        })
    }
}
