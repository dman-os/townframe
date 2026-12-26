// Adapted from `wcmp-demo`'s `http_types` and `client` (see `dynamic.rs`).
// Copyright 2026 The Dialog DB Project
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! `wasi:http@0.3.0` for a guest that serves requests (`handler`) and sends them (`client`),
//! on a `wcmp` linker.
//!
//! This is the host half of a wasip3 HTTP component. [`HttpComponent`] compiles one such
//! component, and [`HttpComponent::call`] runs a request through a fresh instance of it: the
//! request is delivered to `wasi:http/handler#handle`, and whatever the guest sends through
//! `wasi:http/client#send` goes to the [`Egress`] the call was given.
//!
//! Bodies cross the host whole. A guest's body stream is read to its end into memory, up to a
//! cap the caller sets, and a body the host delivers is one stream that ends. Trailers are
//! accepted and dropped, and request options other than the timeouts are not modelled.
//!
//! The function types are the importing component's own (see [`crate::dynamic`]), and every
//! function this module does not model answers an error when called, so a guest that starts
//! calling one fails loudly.

mod body;
mod client;
mod error_code;
mod types;

use core::future::Future;
use core::pin::Pin;
use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use wcmp::Accessor;
use wcmp::Component;
use wcmp::Engine;
use wcmp::Error;
use wcmp::ExternType;
use wcmp::Linker;
use wcmp::MaybeSend;
use wcmp::ResourceDynamic;
use wcmp::Store;
use wcmp::StoreContext;
use wcmp::Val;

use crate::dynamic;
use crate::dynamic::Resources;

pub(super) const TYPES: &str = "wasi:http/types@0.3.0";
const CLIENT: &str = "wasi:http/client@0.3.0";
const HANDLER: &str = "wasi:http/handler@0.3.0";

pub(super) const RESOURCES: Resources = Resources {
    names: &["fields", "request", "response", "request-options"],
    base: 0,
};

/// Why an outgoing `wasi:http/client#send` did not reach an upstream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendError {
    /// The runtime refused the request (`wasi:http/types.error-code::HTTP-request-denied`): no
    /// egress is attached, or the request names an authority the guest is not permitted to reach.
    Denied,
    /// A transport failure (`wasi:http/types.error-code::internal-error`).
    Internal(String),
}

/// A future the guest's egress answers with. `Send` where the polyfill's futures are, which is
/// everywhere but the browser.
#[cfg(not(target_arch = "wasm32"))]
pub type EgressFuture =
    Pin<Box<dyn Future<Output = Result<http::Response<Bytes>, SendError>> + Send>>;
#[cfg(target_arch = "wasm32")]
pub type EgressFuture = Pin<Box<dyn Future<Output = Result<http::Response<Bytes>, SendError>>>>;

/// Where a guest's `wasi:http/client#send` goes. [`SendError::Denied`] is reported as
/// `HTTP-request-denied` and [`SendError::Internal`] as `internal-error`; an HTTP error status is
/// an ordinary response.
///
/// The request's [`Timeouts`] extension carries what the guest set in its `request-options`.
pub trait Egress: MaybeSend + 'static {
    fn send(&self, request: http::Request<Bytes>) -> EgressFuture;
}

/// The timeouts a guest set in its request options, as an extension of the request the
/// [`Egress`] is given. The host does not enforce them: the egress that performs the request
/// does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Timeouts {
    pub connect: Option<Duration>,
    pub first_byte: Option<Duration>,
    pub between_bytes: Option<Duration>,
}

/// Why a call into a guest produced no response.
#[derive(Debug, thiserror::Error)]
pub enum CallError {
    /// The guest trapped, or the polyfill failed running it: the text of the cause.
    #[error("the guest failed: {0}")]
    Trap(String),
    /// The guest's `handle` answered `err(error-code)`: the code, debug-formatted.
    #[error("the guest refused the request: {0}")]
    Refused(String),
    /// A body, request or response, was larger than the call's cap.
    #[error("a body exceeded the call's cap")]
    TooLarge,
}

/// The host side of every HTTP resource of one store, by representation, and the egress the
/// store's guest sends through.
pub struct HttpState {
    next: u32,
    pub(super) fields: HashMap<u32, Fields>,
    pub(super) requests: HashMap<u32, Request>,
    pub(super) responses: HashMap<u32, Response>,
    pub(super) options: HashMap<u32, Timeouts>,
    pub(super) egress: Box<dyn Egress>,
    pub(super) max_body_octets: usize,
}

impl HttpState {
    pub fn new(egress: Box<dyn Egress>, max_body_octets: usize) -> Self {
        Self {
            next: 0,
            fields: HashMap::new(),
            requests: HashMap::new(),
            responses: HashMap::new(),
            options: HashMap::new(),
            egress,
            max_body_octets,
        }
    }

    pub(super) fn rep(&mut self) -> u32 {
        self.next += 1;
        self.next
    }

    pub(super) fn insert_fields(&mut self, fields: Fields) -> u32 {
        let rep = self.rep();
        self.fields.insert(rep, fields);
        rep
    }

    pub(super) fn insert_request(&mut self, request: Request) -> u32 {
        let rep = self.rep();
        self.requests.insert(rep, request);
        rep
    }

    pub(super) fn insert_response(&mut self, response: Response) -> u32 {
        let rep = self.rep();
        self.responses.insert(rep, response);
        rep
    }
}

/// Store data that holds the host side of the HTTP resources.
pub trait HasHttp: MaybeSend + 'static {
    fn http(&mut self) -> &mut HttpState;
}

/// Name and value pairs, in order, and whether the guest may change them (the fields of a
/// request or a response may not once it exists).
#[derive(Clone, Default)]
pub(super) struct Fields {
    pub(super) entries: Vec<(String, Vec<u8>)>,
    pub(super) immutable: bool,
}

/// A body: bytes the host holds, or a `stream<u8>` the guest writes.
pub(super) enum Body {
    Empty,
    Bytes(Vec<u8>),
    Stream(Val),
}

pub(super) struct Request {
    pub(super) method: String,
    pub(super) scheme: Option<String>,
    pub(super) authority: Option<String>,
    pub(super) path_with_query: Option<String>,
    pub(super) headers: Fields,
    pub(super) body: Body,
    pub(super) timeouts: Timeouts,
}

pub(super) struct Response {
    pub(super) status: u16,
    pub(super) headers: Fields,
    pub(super) body: Body,
}

/// Define `wasi:http/types` and `wasi:http/client` on `linker`, with the types `component`
/// imports them under. A component that imports neither leaves the linker as it was.
///
/// # Errors
///
/// The polyfill's error when it refuses a definition.
pub fn define<T: HasHttp>(linker: &mut Linker<T>, component: &Component) -> Result<(), Error> {
    if let Some(items) = dynamic::imported_items(component, TYPES) {
        let mut types = linker.instance(&dynamic::interface(TYPES));
        for item in items {
            let ExternType::Function(ty) = &item.ty else {
                continue;
            };
            let function = item.name.clone();
            types.func_new(
                item.name.clone(),
                RESOURCES.host_signature(component, ty),
                move |mut call, args, results| {
                    let answer = types::call_types(&mut call, &function, args)?;
                    if let (Some(answer), Some(slot)) = (answer, results.first_mut()) {
                        *slot = answer;
                    }
                    Ok(())
                },
            )?;
        }
        // `client` and `handler` name the resources of `types`: each such name is the same
        // resource type, so it is registered with the same identity.
        dynamic::define_resources(linker, component, RESOURCES, |name| {
            Box::new(destructor::<T>(name))
        })?;
    }
    if let Some(ty) = dynamic::imported_items(component, CLIENT)
        .and_then(|items| {
            items.iter().find_map(|item| match &item.ty {
                ExternType::Function(ty) if item.name == "send" => Some(ty),
                _ => None,
            })
        })
        .map(|ty| RESOURCES.host_signature(component, ty))
    {
        linker
            .instance(&dynamic::interface(CLIENT))
            .func_new_concurrent("send", ty, |accessor: &Accessor<T>, args: Vec<Val>| {
                let accessor = accessor.clone();
                async move {
                    let answer = match client::send(&accessor, args).await {
                        Ok(rep) => {
                            let handle = accessor.with(|mut access| {
                                let store = access.store();
                                ResourceDynamic::new_own(rep, RESOURCES.dynamic("response"))
                                    .try_into_resource_any(store)
                            })?;
                            Val::Result(Ok(Some(Box::new(Val::Resource(handle)))))
                        }
                        Err(error) => Val::Result(Err(Some(Box::new(client::error_val(&error))))),
                    };
                    Ok(vec![answer])
                }
            })?;
    }
    Ok(())
}

/// The destructor of the resource `name`, which forgets what the host keeps for the
/// representation the guest drops.
fn destructor<T: HasHttp>(
    name: &'static str,
) -> impl for<'c> Fn(StoreContext<'c, T>, u32) -> Result<(), Error> + Send + Sync + 'static {
    move |mut store, rep| {
        let http = store.data_mut().http();
        match name {
            "fields" => drop(http.fields.remove(&rep)),
            "request" => drop(http.requests.remove(&rep)),
            "response" => drop(http.responses.remove(&rep)),
            _ => drop(http.options.remove(&rep)),
        }
        Ok(())
    }
}

/// The store data of an [`HttpComponent`].
pub struct HttpStore {
    http: HttpState,
}

impl HasHttp for HttpStore {
    fn http(&mut self) -> &mut HttpState {
        &mut self.http
    }
}

/// One wasip3 `wasi:http/handler` component, compiled once and linked once; every
/// [`call`](Self::call) runs in an instance of its own, so a component is stateless between
/// requests, as the nodule contract has it.
pub struct HttpComponent {
    engine: Engine,
    component: Component,
    linker: Linker<HttpStore>,
}

impl HttpComponent {
    /// Compile `bytes` on `engine` and link the WASI host a nodule needs against it. The
    /// component's stdout and stderr go to the process's, each line prefixed `[label]`.
    ///
    /// # Errors
    ///
    /// The polyfill's error when the bytes are not a component, or it imports something the
    /// host does not define.
    pub async fn load(engine: Engine, bytes: &[u8], label: &str) -> Result<Self, Error> {
        let component = Component::new(&engine, bytes).await?;
        let mut linker = Linker::new(&engine);
        crate::define(&mut linker, label)?;
        crate::filesystem::define(&mut linker, &component)?;
        define(&mut linker, &component)?;
        Ok(Self {
            engine,
            component,
            linker,
        })
    }

    /// Deliver `request` to a fresh instance's `handle`, and read back the response it answers,
    /// body included. The guest's own outgoing requests go to `egress`. No body, in either
    /// direction, may exceed `max_body_octets`.
    pub async fn call(
        &self,
        request: http::Request<Bytes>,
        egress: Box<dyn Egress>,
        max_body_octets: usize,
    ) -> Result<http::Response<Bytes>, CallError> {
        let trap = |error: Error| CallError::Trap(error.to_string());
        let (parts, body) = request.into_parts();
        if body.len() > max_body_octets {
            return Err(CallError::TooLarge);
        }
        let mut store = Store::new(
            &self.engine,
            HttpStore {
                http: HttpState::new(egress, max_body_octets),
            },
        )
        .map_err(trap)?;
        let instance = self
            .linker
            .instantiate(&mut store, &self.component)
            .await
            .map_err(trap)?;
        let handle = instance
            .exports()
            .instance(HANDLER)
            .and_then(|handler| handler.func("handle"))
            .ok_or_else(|| CallError::Trap(format!("the component exports no `{HANDLER}`")))?;
        let uri = parts.uri;
        let rep = store.data_mut().http.insert_request(Request {
            method: parts.method.as_str().to_owned(),
            scheme: uri.scheme_str().map(str::to_owned),
            authority: uri
                .authority()
                .map(|authority| authority.as_str().to_owned()),
            path_with_query: uri
                .path_and_query()
                .map(|target| target.as_str().to_owned()),
            headers: Fields {
                entries: parts
                    .headers
                    .iter()
                    .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
                    .collect(),
                immutable: true,
            },
            body: Body::Bytes(body.to_vec()),
            timeouts: Timeouts::default(),
        });
        let delivered = ResourceDynamic::new_own(rep, RESOURCES.dynamic("request"))
            .try_into_resource_any(&mut store.as_context_mut())
            .map_err(trap)?;
        store
            .run_concurrent(async |accessor: &Accessor<HttpStore>| {
                let returned = handle
                    .call_concurrent(accessor, &[Val::Resource(delivered)])
                    .await
                    .map_err(|error| CallError::Trap(error.to_string()))?;
                let response = match returned.first() {
                    Some(Val::Result(Ok(Some(response)))) => match response.as_ref() {
                        Val::Resource(response) if response.owned() => *response,
                        other => {
                            return Err(CallError::Trap(format!("`handle` answered {other:?}")));
                        }
                    },
                    Some(Val::Result(Err(Some(code)))) => {
                        return Err(CallError::Refused(format!("{code:?}")));
                    }
                    other => return Err(CallError::Trap(format!("`handle` answered {other:?}"))),
                };
                let (status, headers, body) = accessor.with(|mut access| {
                    let store = access.store();
                    let rep = response
                        .try_into_resource_dynamic(store)
                        .map_err(|error| CallError::Trap(error.to_string()))?
                        .rep();
                    let http = &mut store.data_mut().http;
                    let max = http.max_body_octets;
                    let response = http.responses.remove(&rep).ok_or_else(|| {
                        CallError::Trap(
                            "`handle` answered a response the host does not hold".into(),
                        )
                    })?;
                    let body = body::read_body(store, response.body, max)
                        .map_err(|error| CallError::Trap(error.to_string()))?;
                    Ok::<_, CallError>((response.status, response.headers, body))
                })?;
                let body = body.await.ok_or(CallError::TooLarge)?;
                let mut answered = http::Response::builder().status(status);
                for (name, value) in &headers.entries {
                    answered = answered.header(name.as_str(), value.as_slice());
                }
                answered.body(Bytes::from(body)).map_err(|error| {
                    CallError::Trap(format!("the guest's response is malformed: {error}"))
                })
            })
            .await
            .map_err(trap)?
    }
}
