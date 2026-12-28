//! Schema admission is outside the renderer and never fetches definitions at use time.
use std::collections::BTreeMap;

use big_cabinet_core::datum::PositionValidator;
use big_cabinet_core::datum::compile_position;
use ciborium::Value;
use clay_guest_session::capabilities::Contract;
use clay_guest_session::capabilities::RowAttachment;
use clay_guest_session::collections::CAPABILITY_ATTACHMENT_TAG;
use clay_guest_session::values::ValueValidator;
use serde_json::Value as Json;
use serde_json::json;

use crate::LexRef;
use crate::LinkContract;
use crate::ValueSchema;

struct Position {
    shape: PositionValidator,
    links: BTreeMap<String, LinkContract>,
}

pub struct ValueSchemas {
    positions: BTreeMap<LexRef, Position>,
    documents: BTreeMap<crate::Nsid, Json>,
}

impl Default for ValueSchemas {
    fn default() -> Self {
        let mut schemas = Self {
            positions: BTreeMap::new(),
            documents: BTreeMap::new(),
        };
        let document: Json = serde_json::from_str(crate::manifest::SHELL_LEXICON).unwrap();
        schemas
            .admit(&[
                ValueSchema {
                    id: LexRef::literal("org.example.clay.shell#rootKey"),
                    document: document.clone(),
                    links: BTreeMap::new(),
                },
                ValueSchema {
                    id: LexRef::literal("org.example.clay.shell#root"),
                    document,
                    links: BTreeMap::from([("/content".into(), LinkContract::Presentation)]),
                },
            ])
            .expect("the built-in root schema is valid");
        schemas
    }
}

impl ValueSchemas {
    #[cfg(test)]
    pub(crate) fn test_rows(linked: bool) -> std::sync::Arc<Self> {
        let mut schemas = Self::default();
        let value = if linked {
            json!({"type":"object", "required":["title", "content"], "properties":{"title":{"type":"string"}, "content":{"type":"unknown"}}})
        } else {
            json!({"type":"string"})
        };
        let document = json!({"lexicon":1,"id":"org.example.clay.test", "defs":{"rowKey":{"type":"string"},"rowValue":value}});
        schemas
            .admit(&[
                ValueSchema {
                    id: LexRef::literal("org.example.clay.test#rowKey"),
                    document: document.clone(),
                    links: BTreeMap::new(),
                },
                ValueSchema {
                    id: LexRef::literal("org.example.clay.test#rowValue"),
                    document,
                    links: linked
                        .then(|| ("/content".into(), LinkContract::Presentation))
                        .into_iter()
                        .collect(),
                },
            ])
            .unwrap();
        std::sync::Arc::new(schemas)
    }

    /// Compile the entire supplier's declarations before making any visible. A document may
    /// expose several positions, but its definitions may not change between positions.
    pub fn admit(&mut self, declarations: &[ValueSchema]) -> Result<(), String> {
        let mut pending = BTreeMap::new();
        let mut docs = BTreeMap::new();
        for ValueSchema {
            id,
            document,
            links,
        } in declarations
        {
            if document["id"].as_str() != Some(id.nsid().as_str())
                || self
                    .documents
                    .get(id.nsid())
                    .or_else(|| docs.get(id.nsid()))
                    .is_some_and(|existing| existing != document)
                || self.positions.contains_key(id)
                || pending.contains_key(id)
            {
                return Err(format!("conflicting schema {id}"));
            }
            let shape = compile_position(
                document,
                &[],
                &json!({"type":"ref", "ref":format!("#{}", id.def())}),
                id.as_str(),
            )
            .map_err(|err| format!("invalid schema {id}: {err}"))?;
            let mut fields = Vec::new();
            link_fields(&document["defs"][id.def()], &mut String::new(), &mut fields);
            if fields.len() != links.len() || fields.iter().any(|path| !links.contains_key(path)) {
                return Err(format!(
                    "{id}: declare a link contract for each unknown field"
                ));
            }
            pending.insert(
                id.clone(),
                Position {
                    shape,
                    links: links.clone(),
                },
            );
            docs.entry(id.nsid().clone())
                .or_insert_with(|| document.clone());
        }
        self.documents.extend(docs);
        self.positions.extend(pending);
        Ok(())
    }

    pub fn contains(&self, schema: &LexRef) -> bool {
        self.positions.contains_key(schema)
    }
}

fn push_field(path: &mut String, field: &str) {
    path.push('/');
    for ch in field.chars() {
        match ch {
            '~' => path.push_str("~0"),
            '/' => path.push_str("~1"),
            _ => path.push(ch),
        }
    }
}

fn link_fields(def: &Json, path: &mut String, fields: &mut Vec<String>) {
    if def["type"] == "unknown" {
        fields.push(path.clone());
    }
    if let Some(properties) = def["properties"].as_object() {
        for (name, child) in properties {
            let len = path.len();
            push_field(path, name);
            link_fields(child, path, fields);
            path.truncate(len);
        }
    }
}

impl ValueValidator for ValueSchemas {
    fn validate(
        &self,
        schema: &LexRef,
        body: &Value,
        attachments: &[RowAttachment],
    ) -> Result<(), String> {
        let position = self
            .positions
            .get(schema)
            .ok_or_else(|| format!("missing schema {schema}"))?;
        let json = position
            .convert(body, attachments, &mut String::new())
            .ok_or_else(|| format!("invalid value or link for {schema}"))?;
        if position.shape.is_valid(&json) {
            Ok(())
        } else {
            Err(format!("value violates {schema}"))
        }
    }
}

impl Position {
    /// Check the tag *before* converting to human form. A map that resembles a link is data,
    /// never authority, and an undeclared property cannot smuggle another capability.
    fn convert(
        &self,
        body: &Value,
        attachments: &[RowAttachment],
        path: &mut String,
    ) -> Option<Json> {
        if let Some(expected) = self.links.get(path) {
            let Value::Tag(CAPABILITY_ATTACHMENT_TAG, operand) = body else {
                return None;
            };
            let index = usize::try_from(operand.as_integer()?).ok()?;
            let actual = match attachments.get(index)? {
                RowAttachment::Bound(publication) if !publication.is_revoked() => {
                    publication.contract()
                }
                RowAttachment::Endpoint(endpoint) => &endpoint.contract,
                _ => return None,
            };
            match (expected, actual) {
                (LinkContract::Presentation, Contract::Presentation) => (),
                (LinkContract::Callback(a), Contract::Call(b)) if a == b => (),
                _ => return None,
            }
            return Some(json!({"$type":crate::LINK_TYPE, "index":index}));
        }
        Some(match body {
            Value::Map(entries) => {
                let mut map = serde_json::Map::new();
                for (key, child) in entries {
                    let key = key.as_text()?;
                    let len = path.len();
                    push_field(path, key);
                    map.insert(key.into(), self.convert(child, attachments, path)?);
                    path.truncate(len);
                }
                Json::Object(map)
            }
            Value::Array(items) => {
                let len = path.len();
                path.push_str("/*");
                let values = items
                    .iter()
                    .map(|item| self.convert(item, attachments, path))
                    .collect::<Option<_>>()?;
                path.truncate(len);
                Json::Array(values)
            }
            Value::Null => Json::Null,
            Value::Bool(v) => Json::Bool(*v),
            Value::Integer(v) => Json::Number(i64::try_from(*v).ok()?.into()),
            Value::Text(v) => Json::String(v.clone()),
            _ => return None,
        })
    }
}
