//! Portable navigation targets. A fragment names a target, not a grant or a local provider.

use std::fmt::Write;

use big_cabinet_core::DatumPin;
use big_cabinet_core::DocId;
use big_cabinet_core::Location as CabinetLocation;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Extra;
use big_cabinet_core::datum::UnknownMember;
use big_cabinet_core::datum::is_nsid;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;

use crate::navigation::View;
use crate::query::FixedDrawer;

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Location {
    Drawer(DrawerLocation),
    Document(DocumentLocation),
    Datum(DatumLocation),
    View(ViewLocation),
    Tool(ToolLocation),
    #[datum(other)]
    Unknown(UnknownMember),
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DrawerLocation {
    pub through: FixedDrawer,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DocumentLocation {
    #[schemars(with = "String")]
    pub document: DocId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through: Option<FixedDrawer>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatumLocation {
    pub subject: DatumPin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through: Option<FixedDrawer>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ViewLocation {
    pub definition: DatumPin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through: Option<FixedDrawer>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// A panel entry contract without a subject. Which provider implements it is local.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolLocation {
    pub contract: String,
    #[serde(flatten)]
    pub extra: Extra,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LocationError {
    #[error("invalid or noncanonical navigation fragment")]
    Invalid,
    #[error("a navigation fragment cannot represent this member or its extensions")]
    Unsupported,
    #[error("a portable location must name a concrete document")]
    Relative,
    #[error("a view location must name a whole org.example.daytxt.view datum")]
    View,
    #[error("a tool contract must be an NSID")]
    Contract,
}

impl Location {
    /// Encode only what can be represented without losing fields or changing the target.
    pub fn fragment(&self) -> Result<String, LocationError> {
        let (mut path, through, extra) = match self {
            Self::Drawer(d) => (format!("#/drawer/{}", drawer(&d.through)?), None, &d.extra),
            Self::Document(d) => (
                format!("#/doc/{}", document_id(&d.document)?),
                d.through.as_ref(),
                &d.extra,
            ),
            Self::Datum(d) => (
                format!("#/datum/{}", segment(&d.subject)?),
                d.through.as_ref(),
                &d.extra,
            ),
            Self::View(v) => {
                let definition = v.definition.location();
                if definition.fragment().is_some()
                    || definition.reference().key().tag().as_str() != View::ID
                {
                    return Err(LocationError::View);
                }
                (
                    format!("#/view/{}", segment(&v.definition)?),
                    v.through.as_ref(),
                    &v.extra,
                )
            }
            Self::Tool(t) => {
                if !is_nsid(&t.contract) {
                    return Err(LocationError::Contract);
                }
                (format!("#/tool/{}", t.contract), None, &t.extra)
            }
            Self::Unknown(_) => return Err(LocationError::Unsupported),
        };
        if !extra.is_empty() {
            return Err(LocationError::Unsupported);
        }
        if let Some(through) = through {
            write!(path, "/via/{}", drawer(through)?).unwrap();
        }
        Ok(path)
    }

    /// Accept only the canonical spelling, including inside the escaped Cabinet address.
    pub fn from_fragment(fragment: &str) -> Result<Self, LocationError> {
        let invalid = LocationError::Invalid;
        let path = fragment.strip_prefix("#/").ok_or(invalid)?;
        let parts: Vec<_> = path.splitn(6, '/').collect();
        let extra = Extra::default();
        let target = match parts.as_slice() {
            ["drawer", through @ ..] => Self::Drawer(DrawerLocation {
                through: parse_drawer(through)?,
                extra,
            }),
            ["tool", contract] => Self::Tool(ToolLocation {
                contract: (*contract).into(),
                extra,
            }),
            [kind, address, suffix @ ..] => {
                let through = match suffix {
                    [] => None,
                    ["via", through @ ..] => Some(parse_drawer(through)?),
                    _ => return Err(invalid),
                };
                match *kind {
                    "doc" => Self::Document(DocumentLocation {
                        document: address.parse().map_err(|_| invalid)?,
                        through,
                        extra,
                    }),
                    "datum" => Self::Datum(DatumLocation {
                        subject: parse_segment(address)?,
                        through,
                        extra,
                    }),
                    "view" => Self::View(ViewLocation {
                        definition: parse_segment(address)?,
                        through,
                        extra,
                    }),
                    _ => return Err(invalid),
                }
            }
            _ => return Err(invalid),
        };
        if target.fragment()? != fragment {
            return Err(invalid);
        }
        Ok(target)
    }
}

/// `<drawer>`, or `<drawer>/<descriptor>` for a drawer read from the older form, so that a link keeps
/// its spelling.
fn drawer(drawer: &FixedDrawer) -> Result<String, LocationError> {
    if !drawer.extra.is_empty() {
        return Err(LocationError::Unsupported);
    }
    Ok(match &drawer.descriptor {
        None => drawer.drawer.to_string(),
        Some(descriptor) => format!("{}/{}", drawer.drawer, document_id(descriptor)?),
    })
}

// Cabinet's ObjKey can carry other widths; a document cannot.
fn document_id(id: &DocId) -> Result<&DocId, LocationError> {
    big_cabinet_core::doc::DocsError::ensure_doc_id(id).map_err(|_| LocationError::Invalid)?;
    Ok(id)
}

fn parse_drawer(parts: &[&str]) -> Result<FixedDrawer, LocationError> {
    let invalid = LocationError::Invalid;
    let (id, descriptor) = match parts {
        [id] => (id, None),
        [id, descriptor] => (id, Some(descriptor.parse().map_err(|_| invalid)?)),
        _ => return Err(invalid),
    };
    Ok(FixedDrawer {
        drawer: id.parse().map_err(|_| invalid)?,
        descriptor,
        extra: Extra::default(),
    })
}

fn segment(pin: &DatumPin) -> Result<String, LocationError> {
    let location = pin.location();
    let ReferenceDocId::Concrete(id) = location.reference().document() else {
        return Err(LocationError::Relative);
    };
    document_id(id)?;
    // A pin keeps its extra fields private; the address alone must account for the whole pin.
    if *pin != DatumPin::new(location.clone()) {
        return Err(LocationError::Unsupported);
    }
    let mut encoded = String::new();
    for byte in location.to_string().bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            write!(encoded, "%{byte:02X}").unwrap();
        }
    }
    Ok(encoded)
}

fn parse_segment(segment: &str) -> Result<DatumPin, LocationError> {
    let invalid = LocationError::Invalid;
    let mut bytes = segment.bytes();
    let mut decoded = Vec::with_capacity(segment.len());
    while let Some(byte) = bytes.next() {
        decoded.push(if byte == b'%' {
            let hex = [bytes.next().ok_or(invalid)?, bytes.next().ok_or(invalid)?];
            u8::from_str_radix(str::from_utf8(&hex).map_err(|_| invalid)?, 16)
                .map_err(|_| invalid)?
        } else {
            byte
        });
    }
    let text = str::from_utf8(&decoded).map_err(|_| invalid)?;
    CabinetLocation::parse(text)
        .map(DatumPin::new)
        .map_err(|_| invalid)
}
