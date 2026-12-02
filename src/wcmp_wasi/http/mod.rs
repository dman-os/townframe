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

mod error_code;

use core::future::Future;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use bytes::Bytes;
use error_code::ErrorCode;
use wcmp::Accessor;
use wcmp::Component;
use wcmp::Engine;
use wcmp::Error;
use wcmp::ExternType;
use wcmp::FutureAny;
use wcmp::FutureConsumer;
use wcmp::FutureReader;
use wcmp::HostCall;
use wcmp::Lift;
use wcmp::Linker;
use wcmp::MaybeSend;
use wcmp::ResourceDynamic;
use wcmp::Source;
use wcmp::Store;
use wcmp::StoreContext;
use wcmp::StreamAny;
use wcmp::StreamConsumer;
use wcmp::StreamReader;
use wcmp::StreamResult;
use wcmp::Val;

use crate::dynamic;
use crate::dynamic::Resources;

const TYPES: &str = "wasi:http/types@0.3.0";
const CLIENT: &str = "wasi:http/client@0.3.0";
const HANDLER: &str = "wasi:http/handler@0.3.0";

const RESOURCES: Resources = Resources {
    names: &["fields", "request", "response", "request-options"],
    base: 0,
};

/// A future the guest's egress answers with. `Send` where the polyfill's futures are, which is
/// everywhere but the browser.
#[cfg(not(target_arch = "wasm32"))]
pub type EgressFuture = Pin<Box<dyn Future<Output = Result<http::Response<Bytes>, String>> + Send>>;
#[cfg(target_arch = "wasm32")]
pub type EgressFuture = Pin<Box<dyn Future<Output = Result<http::Response<Bytes>, String>>>>;

/// Where a guest's `wasi:http/client#send` goes. An `Err` is a transport failure the guest sees
/// as `internal-error`; a refusal or an HTTP error status is an ordinary response.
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
    fields: HashMap<u32, Fields>,
    requests: HashMap<u32, Request>,
    responses: HashMap<u32, Response>,
    options: HashMap<u32, Timeouts>,
    egress: Box<dyn Egress>,
    max_body_octets: usize,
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

    fn rep(&mut self) -> u32 {
        self.next += 1;
        self.next
    }

    fn insert_fields(&mut self, fields: Fields) -> u32 {
        let rep = self.rep();
        self.fields.insert(rep, fields);
        rep
    }

    fn insert_request(&mut self, request: Request) -> u32 {
        let rep = self.rep();
        self.requests.insert(rep, request);
        rep
    }

    fn insert_response(&mut self, response: Response) -> u32 {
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
struct Fields {
    entries: Vec<(String, Vec<u8>)>,
    immutable: bool,
}

/// A body: bytes the host holds, or a `stream<u8>` the guest writes.
enum Body {
    Empty,
    Bytes(Vec<u8>),
    Stream(Val),
}

struct Request {
    method: String,
    scheme: Option<String>,
    authority: Option<String>,
    path_with_query: Option<String>,
    headers: Fields,
    body: Body,
    timeouts: Timeouts,
}

struct Response {
    status: u16,
    headers: Fields,
    body: Body,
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
        for name in RESOURCES.names {
            types.resource(*name, RESOURCES.identity(name), destructor::<T>(name))?;
        }
        for item in items {
            let ExternType::Function(ty) = &item.ty else {
                continue;
            };
            let function = item.name.clone();
            types.func_new(
                item.name.clone(),
                RESOURCES.host_signature(component, ty),
                move |mut call, args, results| {
                    let answer = call_types(&mut call, &function, args)?;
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
        linker.instance(&dynamic::interface(CLIENT)).func_new_concurrent(
            "send",
            ty,
            |accessor: &Accessor<T>, args: Vec<Val>| {
                let accessor = accessor.clone();
                async move {
                    let answer = match send(&accessor, args).await {
                        Ok(rep) => {
                            let handle = accessor.with(|mut access| {
                                let store = access.store();
                                ResourceDynamic::new_own(rep, RESOURCES.dynamic("response"))
                                    .try_into_resource_any(store)
                            })?;
                            Val::Result(Ok(Some(Box::new(Val::Resource(handle)))))
                        }
                        Err(reason) => Val::Result(Err(Some(Box::new(internal_error(&reason))))),
                    };
                    Ok(vec![answer])
                }
            },
        )?;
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

fn unsupported(function: &str) -> Error {
    crate::unsupported(TYPES, function)
}

fn malformed(function: &str, args: &[Val]) -> Error {
    Error::Internal {
        message: format!("`{TYPES}#{function}` was given {args:?}"),
    }
}

/// The representation of the handle `val`, if it is one. An owned handle leaves the store's
/// host table: a function that takes an `own` consumes the resource, and the host keeps what it
/// held by its representation. A borrow stays where it is.
fn rep_of<T: 'static>(
    store: &mut StoreContext<'_, T>,
    val: Option<&Val>,
) -> Result<Option<u32>, Error> {
    match val {
        Some(Val::Resource(handle)) => Ok(Some(handle.try_into_resource_dynamic(store)?.rep())),
        _ => Ok(None),
    }
}

/// A new owned handle of the resource `rep` of the resource type named `resource`.
fn new_handle<T: 'static>(
    store: &mut StoreContext<'_, T>,
    rep: u32,
    resource: &str,
) -> Result<Val, Error> {
    Ok(Val::Resource(
        ResourceDynamic::new_own(rep, RESOURCES.dynamic(resource)).try_into_resource_any(store)?,
    ))
}

fn ok_unit() -> Val {
    Val::Result(Ok(None))
}

/// Run the function `function` of `wasi:http/types` with `args`, and answer its one result, if
/// it has one.
fn call_types<T: HasHttp>(
    call: &mut HostCall<'_, T>,
    function: &str,
    args: &[Val],
) -> Result<Option<Val>, Error> {
    let bad = || malformed(function, args);
    // Every function that takes a handle takes it first.
    let handle = rep_of(call.store(), args.first())?;
    Ok(Some(match function {
        "[constructor]fields" => {
            let rep = call.data_mut().http().insert_fields(Fields::default());
            new_handle(call.store(), rep, "fields")?
        }
        "[static]fields.from-list" => {
            let [Val::List(entries)] = args else {
                return Err(bad());
            };
            let mut fields = Fields::default();
            for entry in entries.iter() {
                let Val::Tuple(pair) = entry else {
                    return Err(bad());
                };
                let [Val::String(name), value] = &pair[..] else {
                    return Err(bad());
                };
                fields
                    .entries
                    .push((name.to_ascii_lowercase(), bytes_of(value).ok_or_else(bad)?));
            }
            let rep = call.data_mut().http().insert_fields(fields);
            Val::Result(Ok(Some(Box::new(new_handle(call.store(), rep, "fields")?))))
        }
        "[method]fields.get" | "[method]fields.has" => {
            let rep = handle.ok_or_else(bad)?;
            let Some(Val::String(name)) = args.get(1) else {
                return Err(bad());
            };
            let fields = call.data_mut().http().fields.get(&rep).ok_or_else(bad)?;
            let mut matching = fields
                .entries
                .iter()
                .filter(|(field, _)| field.eq_ignore_ascii_case(name));
            if function == "[method]fields.has" {
                Val::Bool(matching.next().is_some())
            } else {
                Val::List(matching.map(|(_, value)| bytes_val(value)).collect())
            }
        }
        "[method]fields.copy-all" => {
            let rep = handle.ok_or_else(bad)?;
            let fields = call.data_mut().http().fields.get(&rep).ok_or_else(bad)?;
            Val::List(
                fields
                    .entries
                    .iter()
                    .map(|(name, value)| {
                        Val::Tuple(Box::new([Val::String(name.clone()), bytes_val(value)]))
                    })
                    .collect(),
            )
        }
        "[method]fields.append" | "[method]fields.set" | "[method]fields.delete" => {
            let rep = handle.ok_or_else(bad)?;
            let fields = call.data_mut().http().fields.get_mut(&rep).ok_or_else(bad)?;
            if fields.immutable {
                return Ok(Some(Val::Result(Err(Some(Box::new(Val::Variant {
                    discriminant: "immutable".to_string(),
                    payload: None,
                }))))));
            }
            let Some(Val::String(name)) = args.get(1) else {
                return Err(bad());
            };
            let name = name.to_ascii_lowercase();
            match function {
                "[method]fields.append" => {
                    let value = args.get(2).and_then(bytes_of).ok_or_else(bad)?;
                    fields.entries.push((name, value));
                }
                "[method]fields.set" => {
                    let Some(Val::List(values)) = args.get(2) else {
                        return Err(bad());
                    };
                    fields.entries.retain(|(field, _)| *field != name);
                    for value in values.iter() {
                        fields
                            .entries
                            .push((name.clone(), bytes_of(value).ok_or_else(bad)?));
                    }
                }
                _ => fields.entries.retain(|(field, _)| *field != name),
            }
            ok_unit()
        }
        "[method]fields.clone" => {
            let rep = handle.ok_or_else(bad)?;
            let http = call.data_mut().http();
            let mut fields = http.fields.get(&rep).cloned().ok_or_else(bad)?;
            fields.immutable = false;
            let clone = http.insert_fields(fields);
            new_handle(call.store(), clone, "fields")?
        }
        "[constructor]request-options" => {
            let http = call.data_mut().http();
            let rep = http.rep();
            http.options.insert(rep, Timeouts::default());
            new_handle(call.store(), rep, "request-options")?
        }
        "[method]request-options.get-connect-timeout"
        | "[method]request-options.get-first-byte-timeout"
        | "[method]request-options.get-between-bytes-timeout" => {
            let rep = handle.ok_or_else(bad)?;
            let timeouts = call.data_mut().http().options.get(&rep).ok_or_else(bad)?;
            let timeout = match function {
                "[method]request-options.get-connect-timeout" => timeouts.connect,
                "[method]request-options.get-first-byte-timeout" => timeouts.first_byte,
                _ => timeouts.between_bytes,
            };
            Val::Option(timeout.map(|timeout| Box::new(Val::U64(timeout.as_nanos() as u64))))
        }
        "[method]request-options.set-connect-timeout"
        | "[method]request-options.set-first-byte-timeout"
        | "[method]request-options.set-between-bytes-timeout" => {
            let rep = handle.ok_or_else(bad)?;
            let timeout = match args.get(1) {
                Some(Val::Option(None)) => None,
                Some(Val::Option(Some(nanos))) => match nanos.as_ref() {
                    Val::U64(nanos) => Some(Duration::from_nanos(*nanos)),
                    _ => return Err(bad()),
                },
                _ => return Err(bad()),
            };
            let timeouts = call.data_mut().http().options.get_mut(&rep).ok_or_else(bad)?;
            match function {
                "[method]request-options.set-connect-timeout" => timeouts.connect = timeout,
                "[method]request-options.set-first-byte-timeout" => timeouts.first_byte = timeout,
                _ => timeouts.between_bytes = timeout,
            }
            ok_unit()
        }
        "[static]request.new" => {
            let [_headers, contents, trailers, options] = args else {
                return Err(bad());
            };
            discard::<TrailersOutcome, T>(call.store(), trailers)?;
            let headers_rep = handle.ok_or_else(bad)?;
            let options_rep = match options {
                Val::Option(None) => None,
                Val::Option(Some(options)) => rep_of(call.store(), Some(options))?,
                _ => return Err(bad()),
            };
            let body = body_of(contents).ok_or_else(bad)?;
            let http = call.data_mut().http();
            let mut headers = http.fields.remove(&headers_rep).ok_or_else(bad)?;
            headers.immutable = true;
            let timeouts = options_rep
                .and_then(|rep| http.options.get(&rep).copied())
                .unwrap_or_default();
            let rep = http.insert_request(Request {
                method: "GET".to_string(),
                scheme: None,
                authority: None,
                path_with_query: None,
                headers,
                body,
                timeouts,
            });
            let request = new_handle(call.store(), rep, "request")?;
            Val::Tuple(Box::new([request, transmitted(call.store())?]))
        }
        "[method]request.get-method" => {
            method_val(&request(call, handle).ok_or_else(bad)?.method)
        }
        "[method]request.set-method" => {
            let method = args.get(1).and_then(method_of).ok_or_else(bad)?;
            request_mut(call, handle).ok_or_else(bad)?.method = method;
            ok_unit()
        }
        "[method]request.get-path-with-query" => option_string(
            request(call, handle)
                .ok_or_else(bad)?
                .path_with_query
                .clone(),
        ),
        "[method]request.set-path-with-query" => {
            let value = args.get(1).and_then(string_option).ok_or_else(bad)?;
            request_mut(call, handle).ok_or_else(bad)?.path_with_query = value;
            ok_unit()
        }
        "[method]request.get-authority" => {
            option_string(request(call, handle).ok_or_else(bad)?.authority.clone())
        }
        "[method]request.set-authority" => {
            let value = args.get(1).and_then(string_option).ok_or_else(bad)?;
            request_mut(call, handle).ok_or_else(bad)?.authority = value;
            ok_unit()
        }
        "[method]request.get-scheme" => {
            let scheme = request(call, handle).ok_or_else(bad)?.scheme.clone();
            Val::Option(scheme.map(|scheme| Box::new(scheme_val(&scheme))))
        }
        "[method]request.set-scheme" => {
            let value = match args.get(1) {
                Some(Val::Option(None)) => None,
                Some(Val::Option(Some(scheme))) => Some(scheme_of(scheme).ok_or_else(bad)?),
                _ => return Err(bad()),
            };
            request_mut(call, handle).ok_or_else(bad)?.scheme = value;
            ok_unit()
        }
        "[method]request.get-headers" => {
            let headers = request(call, handle).ok_or_else(bad)?.headers.clone();
            new_fields(call, headers)?
        }
        "[method]response.get-headers" => {
            let rep = handle.ok_or_else(bad)?;
            let headers = call
                .data_mut()
                .http()
                .responses
                .get(&rep)
                .ok_or_else(bad)?
                .headers
                .clone();
            new_fields(call, headers)?
        }
        "[static]response.new" => {
            let [_headers, contents, trailers] = args else {
                return Err(bad());
            };
            discard::<TrailersOutcome, T>(call.store(), trailers)?;
            let headers_rep = handle.ok_or_else(bad)?;
            let body = body_of(contents).ok_or_else(bad)?;
            let http = call.data_mut().http();
            let mut headers = http.fields.remove(&headers_rep).ok_or_else(bad)?;
            headers.immutable = true;
            let rep = http.insert_response(Response {
                status: 200,
                headers,
                body,
            });
            let response = new_handle(call.store(), rep, "response")?;
            Val::Tuple(Box::new([response, transmitted(call.store())?]))
        }
        "[method]response.get-status-code" => {
            let rep = handle.ok_or_else(bad)?;
            Val::U16(
                call.data_mut()
                    .http()
                    .responses
                    .get(&rep)
                    .ok_or_else(bad)?
                    .status,
            )
        }
        "[method]response.set-status-code" => {
            let Some(Val::U16(status)) = args.get(1) else {
                return Err(bad());
            };
            let status = *status;
            let rep = handle.ok_or_else(bad)?;
            call.data_mut()
                .http()
                .responses
                .get_mut(&rep)
                .ok_or_else(bad)?
                .status = status;
            ok_unit()
        }
        "[static]request.consume-body" | "[static]response.consume-body" => {
            let rep = handle.ok_or_else(bad)?;
            // How the guest's receipt of the body went: read, and kept nowhere.
            discard::<Result<(), ErrorCode>, T>(call.store(), args.get(1).ok_or_else(bad)?)?;
            let http = call.data_mut().http();
            let body = if function == "[static]request.consume-body" {
                http.requests.remove(&rep).map(|request| request.body)
            } else {
                http.responses.remove(&rep).map(|response| response.body)
            }
            .ok_or_else(bad)?;
            let stream = match body {
                Body::Stream(stream) => stream,
                Body::Empty => host_stream(call.store(), Vec::new())?,
                Body::Bytes(bytes) => host_stream(call.store(), bytes)?,
            };
            let trailers = FutureReader::new(call.store(), async {
                Ok::<_, Error>(TrailersOutcome::Ok(None))
            })?;
            let trailers = FutureAny::try_from_future_reader(call.store(), trailers)?;
            Val::Tuple(Box::new([stream, Val::Future(trailers)]))
        }
        _ => return Err(unsupported(function)),
    }))
}

/// The future `request.new` and `response.new` answer beside the resource: it resolves `ok` at
/// once, because the host never fails to take a body it reads whole.
fn transmitted<T: 'static>(store: &mut StoreContext<'_, T>) -> Result<Val, Error> {
    let transmitted =
        FutureReader::new(store, async { Ok::<_, Error>(Ok::<(), ErrorCode>(())) })?;
    Ok(Val::Future(FutureAny::try_from_future_reader(
        store,
        transmitted,
    )?))
}

fn body_of(contents: &Val) -> Option<Body> {
    match contents {
        Val::Option(None) => Some(Body::Empty),
        Val::Option(Some(stream)) => Some(Body::Stream(stream.as_ref().clone())),
        _ => None,
    }
}

/// A stream the host writes `bytes` to and then ends, as the untyped value a host function
/// answers.
fn host_stream<T: 'static>(store: &mut StoreContext<'_, T>, bytes: Vec<u8>) -> Result<Val, Error> {
    let reader = StreamReader::new(store, bytes)?;
    Ok(Val::Stream(StreamAny::try_from_stream_reader(
        store, reader,
    )?))
}

fn request<'c, T: HasHttp>(call: &'c mut HostCall<'_, T>, rep: Option<u32>) -> Option<&'c Request> {
    call.data_mut().http().requests.get(&rep?)
}

fn request_mut<'c, T: HasHttp>(
    call: &'c mut HostCall<'_, T>,
    rep: Option<u32>,
) -> Option<&'c mut Request> {
    call.data_mut().http().requests.get_mut(&rep?)
}

/// A new immutable `fields` resource that holds `fields`.
fn new_fields<T: HasHttp>(call: &mut HostCall<'_, T>, mut fields: Fields) -> Result<Val, Error> {
    fields.immutable = true;
    let rep = call.data_mut().http().insert_fields(fields);
    new_handle(call.store(), rep, "fields")
}

fn bytes_of(val: &Val) -> Option<Vec<u8>> {
    let Val::List(items) = val else {
        return None;
    };
    items
        .iter()
        .map(|item| match item {
            Val::U8(byte) => Some(*byte),
            _ => None,
        })
        .collect()
}

fn bytes_val(bytes: &[u8]) -> Val {
    Val::List(bytes.iter().map(|byte| Val::U8(*byte)).collect())
}

fn option_string(value: Option<String>) -> Val {
    Val::Option(value.map(|value| Box::new(Val::String(value))))
}

fn string_option(val: &Val) -> Option<Option<String>> {
    match val {
        Val::Option(None) => Some(None),
        Val::Option(Some(text)) => match text.as_ref() {
            Val::String(text) => Some(Some(text.clone())),
            _ => None,
        },
        _ => None,
    }
}

/// The cases of `method`, in the order WIT declares them, and the method each names.
const METHODS: [(&str, &str); 9] = [
    ("get", "GET"),
    ("head", "HEAD"),
    ("post", "POST"),
    ("put", "PUT"),
    ("delete", "DELETE"),
    ("connect", "CONNECT"),
    ("options", "OPTIONS"),
    ("trace", "TRACE"),
    ("patch", "PATCH"),
];

fn method_val(method: &str) -> Val {
    match METHODS.iter().find(|(_, name)| *name == method) {
        Some((case, _)) => Val::Variant {
            discriminant: (*case).to_string(),
            payload: None,
        },
        None => Val::Variant {
            discriminant: "other".to_string(),
            payload: Some(Box::new(Val::String(method.to_string()))),
        },
    }
}

fn method_of(val: &Val) -> Option<String> {
    let Val::Variant {
        discriminant,
        payload,
    } = val
    else {
        return None;
    };
    if discriminant == "other" {
        return match payload.as_deref() {
            Some(Val::String(name)) => Some(name.clone()),
            _ => None,
        };
    }
    METHODS
        .iter()
        .find(|(case, _)| case == discriminant)
        .map(|(_, name)| (*name).to_string())
}

fn scheme_val(scheme: &str) -> Val {
    match scheme {
        "http" => Val::Variant {
            discriminant: "HTTP".to_string(),
            payload: None,
        },
        "https" => Val::Variant {
            discriminant: "HTTPS".to_string(),
            payload: None,
        },
        other => Val::Variant {
            discriminant: "other".to_string(),
            payload: Some(Box::new(Val::String(other.to_string()))),
        },
    }
}

fn scheme_of(val: &Val) -> Option<String> {
    let Val::Variant {
        discriminant,
        payload,
    } = val
    else {
        return None;
    };
    match (discriminant.as_str(), payload.as_deref()) {
        ("HTTP", None) => Some("http".to_string()),
        ("HTTPS", None) => Some("https".to_string()),
        ("other", Some(Val::String(scheme))) => Some(scheme.clone()),
        _ => None,
    }
}

fn internal_error(reason: &str) -> Val {
    Val::Variant {
        discriminant: "internal-error".to_string(),
        payload: Some(Box::new(Val::Option(Some(Box::new(Val::String(
            reason.to_string(),
        )))))),
    }
}

/// What a body consumer took, whether the stream ended, and whether it went over the cap.
#[derive(Default)]
struct Collected {
    bytes: Vec<u8>,
    ended: bool,
    over_cap: bool,
    waker: Option<Waker>,
}

/// A consumer that collects the bytes of a body stream, up to `max` of them.
struct Collects {
    collected: Arc<Mutex<Collected>>,
    max: usize,
}

impl<T: 'static> StreamConsumer<T> for Collects {
    type Item = u8;

    fn poll_consume(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        store: &mut StoreContext<'_, T>,
        mut source: Source<'_, u8>,
        _finish: bool,
    ) -> Poll<Result<StreamResult, Error>> {
        let count = source.remaining();
        let mut collected = lock(&self.collected);
        if collected.bytes.len().saturating_add(count) > self.max {
            // Stop reading: the stream is dropped and the body is refused, so a guest cannot
            // make the host hold more than the cap.
            collected.over_cap = true;
            return Poll::Ready(Ok(StreamResult::Cancelled));
        }
        let mut bytes = Vec::with_capacity(count);
        source.read(store, &mut bytes, count)?;
        collected.bytes.extend(bytes);
        Poll::Ready(Ok(StreamResult::Completed))
    }
}

impl Drop for Collects {
    /// The store drops the consumer once the guest drops the stream's writable end, or once it
    /// is cancelled: the body is whole, or refused.
    fn drop(&mut self) {
        let waker = {
            let mut collected = lock(&self.collected);
            collected.ended = true;
            collected.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Start reading `body` in `store`, and answer a future of its bytes (`None` over the cap). The
/// future resolves only while a driver runs turns of the store, such as the `run_concurrent`
/// around the call that made the body.
fn read_body<T: 'static>(
    store: &mut StoreContext<'_, T>,
    body: Body,
    max: usize,
) -> Result<impl Future<Output = Option<Vec<u8>>> + use<T>, Error> {
    let collected = Arc::new(Mutex::new(Collected::default()));
    match body {
        Body::Empty => lock(&collected).ended = true,
        Body::Bytes(bytes) => {
            let mut collected = lock(&collected);
            collected.over_cap = bytes.len() > max;
            collected.bytes = bytes;
            collected.ended = true;
        }
        Body::Stream(Val::Stream(stream)) => {
            stream.try_into_stream_reader::<u8>()?.pipe(
                store,
                Collects {
                    collected: Arc::clone(&collected),
                    max,
                },
            )?;
        }
        Body::Stream(other) => {
            return Err(Error::Internal {
                message: format!("a body is a `stream<u8>`, not {other:?}"),
            });
        }
    }
    Ok(core::future::poll_fn(move |cx| {
        let mut collected = lock(&collected);
        if collected.ended {
            Poll::Ready(if collected.over_cap {
                None
            } else {
                Some(core::mem::take(&mut collected.bytes))
            })
        } else {
            collected.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }))
}

/// A consumer that reads the one value of a future a guest handed the host, and keeps none of
/// it. A guest that hands the host the readable end of a future, such as a request's trailers,
/// writes the value and waits for that write to complete before its task can end; a host that
/// only dropped the end would leave the task waiting forever.
struct Discards<T>(core::marker::PhantomData<fn() -> T>);

impl<T: Lift + 'static, D: 'static> FutureConsumer<D> for Discards<T> {
    type Item = T;

    fn poll_consume(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        store: &mut StoreContext<'_, D>,
        mut source: Source<'_, T>,
        _finish: bool,
    ) -> Poll<Result<(), Error>> {
        let mut values = Vec::new();
        source.read(store, &mut values, 1)?;
        Poll::Ready(Ok(()))
    }
}

fn discard<T: Lift + 'static, D: 'static>(
    store: &mut StoreContext<'_, D>,
    val: &Val,
) -> Result<(), Error> {
    let Val::Future(future) = val else {
        return Err(Error::Internal {
            message: format!("not a future: {val:?}"),
        });
    };
    future
        .clone()
        .try_into_future_reader::<T>()?
        .pipe(store, Discards::<T>(core::marker::PhantomData))
}

/// The payload of a trailers future: `result<option<trailers>, error-code>`. The trailers are an
/// `own<fields>` the host reads only to let the guest's write complete, and drops.
type TrailersOutcome = Result<Option<ResourceDynamic>, ErrorCode>;

/// Send the request `args` holds through the egress, and answer the representation of the
/// response the host keeps, or why there is none.
async fn send<T: HasHttp>(accessor: &Accessor<T>, args: Vec<Val>) -> Result<u32, String> {
    let handle = match args.first() {
        Some(Val::Resource(handle)) if handle.owned() => *handle,
        other => return Err(format!("`send` was given {other:?}")),
    };
    // The host takes the request over: its handle leaves the store's host table.
    let rep = accessor
        .with(|mut access| handle.try_into_resource_dynamic(access.store()))
        .map_err(|error| error.to_string())?
        .rep();
    let (request, body, max) = accessor.with(|mut access| {
        let store = access.store();
        let max = store.data_mut().http().max_body_octets;
        let request = store
            .data_mut()
            .http()
            .requests
            .remove(&rep)
            .ok_or_else(|| "`send` was given a request the host does not hold".to_string())?;
        let body = read_body(store, request.body, max).map_err(|error| error.to_string())?;
        Ok::<_, String>((
            (
                request.method,
                request.scheme,
                request.authority,
                request.path_with_query,
                request.headers,
                request.timeouts,
            ),
            body,
            max,
        ))
    })?;
    let body = body
        .await
        .ok_or_else(|| format!("a request body over {max} bytes"))?;
    let (method, scheme, authority, path, headers, timeouts) = request;
    let request = build_request(method, scheme, authority, path, &headers, body, timeouts)?;
    // The egress is the store's own, but it is not held across the await: `send` returns a
    // future that owns what it needs.
    let sending = accessor.with(|mut access| access.data_mut().http().egress.send(request));
    let response = sending.await?;
    let (parts, body) = response.into_parts();
    Ok(accessor.with(|mut access| {
        access.data_mut().http().insert_response(Response {
            status: parts.status.as_u16(),
            headers: Fields {
                entries: parts
                    .headers
                    .iter()
                    .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
                    .collect(),
                immutable: true,
            },
            body: Body::Bytes(body.to_vec()),
        })
    }))
}

fn build_request(
    method: String,
    scheme: Option<String>,
    authority: Option<String>,
    path: Option<String>,
    headers: &Fields,
    body: Vec<u8>,
    timeouts: Timeouts,
) -> Result<http::Request<Bytes>, String> {
    let uri = http::Uri::builder()
        .scheme(scheme.as_deref().unwrap_or("http"))
        .authority(authority.ok_or("a request names no authority")?)
        .path_and_query(path.as_deref().unwrap_or("/"))
        .build()
        .map_err(|error| format!("the request's target is not a URI: {error}"))?;
    let mut request = http::Request::builder()
        .method(method.as_str())
        .uri(uri)
        .body(Bytes::from(body))
        .map_err(|error| format!("the request is malformed: {error}"))?;
    for (name, value) in &headers.entries {
        request.headers_mut().append(
            http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|error| format!("header name {name:?}: {error}"))?,
            http::HeaderValue::from_bytes(value)
                .map_err(|error| format!("header {name:?} value: {error}"))?,
        );
    }
    request.extensions_mut().insert(timeouts);
    Ok(request)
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
            authority: uri.authority().map(|authority| authority.as_str().to_owned()),
            path_with_query: uri.path_and_query().map(|target| target.as_str().to_owned()),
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
                        other => return Err(CallError::Trap(format!("`handle` answered {other:?}"))),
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
                        CallError::Trap("`handle` answered a response the host does not hold".into())
                    })?;
                    let body = read_body(store, response.body, max)
                        .map_err(|error| CallError::Trap(error.to_string()))?;
                    Ok::<_, CallError>((response.status, response.headers, body))
                })?;
                let body = body.await.ok_or(CallError::TooLarge)?;
                let mut answered = http::Response::builder().status(status);
                for (name, value) in &headers.entries {
                    answered = answered.header(name.as_str(), value.as_slice());
                }
                answered
                    .body(Bytes::from(body))
                    .map_err(|error| CallError::Trap(format!("the guest's response is malformed: {error}")))
            })
            .await
            .map_err(trap)?
    }
}
