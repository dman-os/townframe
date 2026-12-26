// Adapted from `wcmp-demo`'s `client` (see `dynamic.rs`).
// Copyright 2026 The Dialog DB Project
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Host implementation of `wasi:http/client@0.3.0#send`.

use bytes::Bytes;
use wcmp::Accessor;
use wcmp::Val;

use super::Body;
use super::Fields;
use super::HasHttp;
use super::Response;
use super::SendError;
use super::Timeouts;
use super::body::read_body;

pub(super) fn error_val(error: &SendError) -> Val {
    match error {
        SendError::Denied => Val::Variant {
            discriminant: "HTTP-request-denied".to_string(),
            payload: None,
        },
        SendError::Internal(reason) => Val::Variant {
            discriminant: "internal-error".to_string(),
            payload: Some(Box::new(Val::Option(Some(Box::new(Val::String(
                reason.clone(),
            )))))),
        },
    }
}

/// Send the request `args` holds through the egress, and answer the representation of the
/// response the host keeps, or why there is none.
pub(super) async fn send<T: HasHttp>(
    accessor: &Accessor<T>,
    args: Vec<Val>,
) -> Result<u32, SendError> {
    let handle = match args.first() {
        Some(Val::Resource(handle)) if handle.owned() => *handle,
        other => return Err(SendError::Internal(format!("`send` was given {other:?}"))),
    };
    // The host takes the request over: its handle leaves the store's host table.
    let rep = accessor
        .with(|mut access| handle.try_into_resource_dynamic(access.store()))
        .map_err(|error| SendError::Internal(error.to_string()))?
        .rep();
    let (request, body, max) = accessor
        .with(|mut access| {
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
        })
        .map_err(SendError::Internal)?;
    let body = body
        .await
        .ok_or_else(|| SendError::Internal(format!("a request body over {max} bytes")))?;
    let (method, scheme, authority, path, headers, timeouts) = request;
    let request = build_request(method, scheme, authority, path, &headers, body, timeouts)
        .map_err(SendError::Internal)?;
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
