//! A manifest's declared contributions as installable rows (ADR 031 §3, §4, §7). Installation
//! writes them into the package's manifest installation scope of each target collection, so
//! they are visible while the package is stopped; the package's runtime writes use another
//! scope key, so reinstalling the manifest never drops them.
use std::collections::BTreeMap;

use ciborium::Value;
use clay_guest_session::capabilities::PublicationEndpoint;
use clay_guest_session::capabilities::RowAttachment;
use clay_guest_session::collections::CAPABILITY_ATTACHMENT_TAG;
use clay_guest_session::collections::CollectionValue;
use clay_host::MicroId;

use crate::manifest::LINK_TYPE;
use crate::manifest::Sidecar;

const MANIFEST_SCOPE_SUFFIX: &str = "/manifest";

/// The installation scope that holds `micro`'s manifest-declared rows.
pub fn manifest_scope(micro: &MicroId) -> Vec<u8> {
    format!("{micro}{MANIFEST_SCOPE_SUFFIX}").into_bytes()
}

/// Whether an installation scope is some micro's [`manifest_scope`], and not its [`runtime_scope`].
pub fn is_manifest_scope(scope_key: &[u8]) -> bool {
    scope_key.ends_with(MANIFEST_SCOPE_SUFFIX.as_bytes())
}

/// The installation scope for `micro`'s own durable runtime writes, kept apart from
/// [`manifest_scope`] so a manifest reinstall replaces only the declared rows.
pub fn runtime_scope(micro: &MicroId) -> Vec<u8> {
    format!("{micro}/runtime").into_bytes()
}

/// Rows keyed by the contributing request's binding, then by encoded key. The composition
/// resolves each binding to a collection and installs the rows with
/// `RegistrationCollection::install` into [`manifest_scope`].
pub type DeclaredRows = BTreeMap<String, BTreeMap<Vec<u8>, Option<CollectionValue>>>;

/// The rows `sidecar` declares for the micro installed as `micro`, grouped by binding (validation guarantees each
/// names a collection request with write access). A key is the CBOR text of the declared key. The value is
/// the row body as JSON; the typed object `{"$type": LINK_TYPE, "index": n}` stands for the reserved
/// link tag over index `n` (JSON has no tags). Each declared link becomes the
/// endpoint of one of the package's own endpoints, so the stored row never retains the
/// provider (ADR 031 §7).
pub fn declared_rows(
    micro: &crate::manifest::MicroId,
    sidecar: &Sidecar,
) -> Result<DeclaredRows, String> {
    sidecar.validate()?;
    let micro = &MicroId::from(micro);
    let manifest = &sidecar.manifest;
    let mut bindings = DeclaredRows::new();
    for contribution in &manifest.contributions {
        if contribution.links.len()
            > clay_guest_session::collections::CollectionLimits::default().capabilities_per_value
        {
            return Err(format!(
                "contribution {:?} has too many links",
                contribution.id
            ));
        }
        let mut attachments = vec![None; contribution.links.len()];
        for link in &contribution.links {
            let endpoint = manifest
                .endpoints
                .get(&link.endpoint)
                .expect("validate checked that the link names a declared endpoint");
            let Some(contract) = super::admitted_endpoint(endpoint) else {
                return Err(format!(
                    "contribution {:?} links {:?}, which is not a servable endpoint",
                    contribution.id, link.endpoint
                ));
            };
            let slot = usize::try_from(link.index)
                .ok()
                .and_then(|index| attachments.get_mut(index))
                .ok_or_else(|| {
                    format!(
                        "contribution {:?} links index {} but declares {} links",
                        contribution.id,
                        link.index,
                        contribution.links.len()
                    )
                })?;
            if slot
                .replace(RowAttachment::Endpoint(PublicationEndpoint {
                    micro: micro.clone(),
                    publication: link.endpoint.clone(),
                    contract,
                }))
                .is_some()
            {
                return Err(format!(
                    "contribution {:?} links index {} twice",
                    contribution.id, link.index
                ));
            }
        }
        let attachments: Vec<RowAttachment> = attachments
            .into_iter()
            .collect::<Option<_>>()
            .ok_or_else(|| {
                format!(
                    "contribution {:?} leaves a link index undeclared",
                    contribution.id
                )
            })?;
        let mut body = Vec::new();
        let encoded = cbor(&contribution.value).map_err(|reason| {
            format!(
                "contribution {:?} has invalid link: {reason}",
                contribution.id
            )
        })?;
        ciborium::into_writer(&encoded, &mut body).expect("CBOR encoding of an in-memory value");
        let mut key = Vec::new();
        ciborium::into_writer(&contribution.key, &mut key)
            .expect("CBOR encoding of an in-memory value");
        let rows = bindings.entry(contribution.binding.clone()).or_default();
        if rows
            .insert(key, Some(CollectionValue { body, attachments }))
            .is_some()
        {
            return Err(format!(
                "contribution {:?} duplicates key {:?} of binding {}",
                contribution.id, contribution.key, contribution.binding
            ));
        }
    }
    Ok(bindings)
}

/// A JSON value as CBOR, with `{"$type": LINK_TYPE, "index": n}` as the link tag.
fn cbor(json: &serde_json::Value) -> Result<Value, String> {
    use serde_json::Value as Json;
    Ok(match json {
        Json::Null => Value::Null,
        Json::Bool(flag) => Value::Bool(*flag),
        Json::Number(number) => match (number.as_u64(), number.as_i64()) {
            (Some(unsigned), _) => Value::Integer(unsigned.into()),
            (_, Some(signed)) => Value::Integer(signed.into()),
            _ => Value::Float(number.as_f64().expect("a JSON number is a finite float")),
        },
        Json::String(text) => Value::Text(text.clone()),
        Json::Array(items) => Value::Array(items.iter().map(cbor).collect::<Result<_, _>>()?),
        Json::Object(members) => {
            if members.get("$type").and_then(Json::as_str) == Some(LINK_TYPE) {
                if members.len() != 2 {
                    return Err(format!("`{LINK_TYPE}` must carry only `$type` and `index`"));
                }
                let index = members.get("index").and_then(Json::as_u64).ok_or_else(|| {
                    format!("`{LINK_TYPE}` requires a non-negative integer `index`")
                })?;
                return Ok(Value::Tag(
                    CAPABILITY_ATTACHMENT_TAG,
                    Box::new(Value::Integer(index.into())),
                ));
            }
            Value::Map(
                members
                    .iter()
                    .map(|(name, member)| Ok((Value::Text(name.clone()), cbor(member)?)))
                    .collect::<Result<_, String>>()?,
            )
        }
    })
}
