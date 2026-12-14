// Adapted from `wcmp-demo`'s `http_types` (see `dynamic.rs`).
// Copyright 2026 The Dialog DB Project
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Host dispatch for `wasi:http/types@0.3.0`.

use std::time::Duration;

use wcmp::Error;
use wcmp::FutureAny;
use wcmp::FutureReader;
use wcmp::HostCall;
use wcmp::ResourceDynamic;
use wcmp::StoreContext;
use wcmp::Val;

use super::Body;
use super::Fields;
use super::HasHttp;
use super::RESOURCES;
use super::Request;
use super::Response;
use super::TYPES;
use super::Timeouts;
use super::body::TrailersOutcome;
use super::body::discard;
use super::body::host_stream;
use super::error_code::ErrorCode;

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
pub(super) fn call_types<T: HasHttp>(
    call: &mut HostCall<'_, T>,
    function: &str,
    args: &[Val],
) -> Result<Option<Val>, Error> {
    // Every function that takes a handle takes it first.
    let handle = rep_of(call.store(), args.first())?;
    let answer = if function == "[constructor]fields"
        || function.starts_with("[static]fields.")
        || function.starts_with("[method]fields.")
    {
        call_fields(call, function, handle, args)?
    } else if function == "[constructor]request-options"
        || function.starts_with("[method]request-options.")
    {
        call_options(call, function, handle, args)?
    } else if function == "[static]request.consume-body"
        || function == "[static]response.consume-body"
    {
        consume_body(call, function, handle, args)?
    } else if function.starts_with("[static]request.") || function.starts_with("[method]request.") {
        call_request(call, function, handle, args)?
    } else if function.starts_with("[static]response.") || function.starts_with("[method]response.")
    {
        call_response(call, function, handle, args)?
    } else {
        return Err(unsupported(function));
    };
    Ok(Some(answer))
}

fn call_fields<T: HasHttp>(
    call: &mut HostCall<'_, T>,
    function: &str,
    handle: Option<u32>,
    args: &[Val],
) -> Result<Val, Error> {
    let bad = || malformed(function, args);
    Ok(match function {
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
            let fields = call
                .data_mut()
                .http()
                .fields
                .get_mut(&rep)
                .ok_or_else(bad)?;
            if fields.immutable {
                return Ok(Val::Result(Err(Some(Box::new(Val::Variant {
                    discriminant: "immutable".to_string(),
                    payload: None,
                })))));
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
        _ => return Err(unsupported(function)),
    })
}

fn call_options<T: HasHttp>(
    call: &mut HostCall<'_, T>,
    function: &str,
    handle: Option<u32>,
    args: &[Val],
) -> Result<Val, Error> {
    let bad = || malformed(function, args);
    Ok(match function {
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
            let timeouts = call
                .data_mut()
                .http()
                .options
                .get_mut(&rep)
                .ok_or_else(bad)?;
            match function {
                "[method]request-options.set-connect-timeout" => timeouts.connect = timeout,
                "[method]request-options.set-first-byte-timeout" => timeouts.first_byte = timeout,
                _ => timeouts.between_bytes = timeout,
            }
            ok_unit()
        }
        _ => return Err(unsupported(function)),
    })
}

fn call_request<T: HasHttp>(
    call: &mut HostCall<'_, T>,
    function: &str,
    handle: Option<u32>,
    args: &[Val],
) -> Result<Val, Error> {
    let bad = || malformed(function, args);
    Ok(match function {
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
        "[method]request.get-method" => method_val(&request(call, handle).ok_or_else(bad)?.method),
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
        _ => return Err(unsupported(function)),
    })
}

fn call_response<T: HasHttp>(
    call: &mut HostCall<'_, T>,
    function: &str,
    handle: Option<u32>,
    args: &[Val],
) -> Result<Val, Error> {
    let bad = || malformed(function, args);
    Ok(match function {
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
        _ => return Err(unsupported(function)),
    })
}

fn consume_body<T: HasHttp>(
    call: &mut HostCall<'_, T>,
    function: &str,
    handle: Option<u32>,
    args: &[Val],
) -> Result<Val, Error> {
    let bad = || malformed(function, args);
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
    Ok(Val::Tuple(Box::new([stream, Val::Future(trailers)])))
}

/// The future `request.new` and `response.new` answer beside the resource: it resolves `ok` at
/// once, because the host never fails to take a body it reads whole.
fn transmitted<T: 'static>(store: &mut StoreContext<'_, T>) -> Result<Val, Error> {
    let transmitted = FutureReader::new(store, async { Ok::<_, Error>(Ok::<(), ErrorCode>(())) })?;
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

pub(super) fn bytes_of(val: &Val) -> Option<Vec<u8>> {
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

pub(super) fn bytes_val(bytes: &[u8]) -> Val {
    Val::List(bytes.iter().map(|byte| Val::U8(*byte)).collect())
}

pub(super) fn option_string(value: Option<String>) -> Val {
    Val::Option(value.map(|value| Box::new(Val::String(value))))
}

pub(super) fn string_option(val: &Val) -> Option<Option<String>> {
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
