//! Renders the Lexicons and sidecars a crate checks in as the "Methods" and "Datums" sections of its
//! `public.md`.
//!
//! The text is for a reviewer, so it reads as Rust with three liberties: `name?` is a member that
//! may be absent, `A | B` is a union or a set of strings, and an NSID stands for the type another
//! file declares. It leaves out descriptions, which are the types' doc comments. Any keyword it has
//! no spelling for is printed as it is, so a change never goes unseen.
//!
//! A Lexicon has no map type and calls one `unknown`. The sidecar beside it states the map's values,
//! in JSON Schema, so the two vocabularies are read by one function.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use lexicon_contract::Contract;
use lexicon_contract::items;
use lexicon_contract::stability::Declared;
use serde_json::Map;
use serde_json::Value;

/// Empty when the crate has no contract.
pub fn sections(contracts: &[Contract]) -> String {
    let (methods, datums): (Vec<_>, Vec<_>) = contracts
        .iter()
        .partition(|contract| main(contract).is_some_and(|main| is_method(&main["type"])));
    let (datum_blocks, datum_types) = self::datums(&datums);
    let mut text = String::new();
    for (title, mut blocks, contracts) in [
        ("Methods", self::methods(&methods), &methods),
        ("Datums", datum_blocks, &datums),
    ] {
        if contracts.is_empty() {
            continue;
        }
        let carried: BTreeSet<_> = contracts.iter().copied().flat_map(carried).collect();
        blocks.extend(
            carried
                .difference(&datum_types)
                .map(|(_, text)| text.clone()),
        );
        let blocks = blocks.join("\n\n");
        text.push_str(&format!("\n## {title}\n\n```rust\n{blocks}\n```\n"));
    }
    text
}

fn main(contract: &Contract) -> Option<&Value> {
    contract.lexicon["defs"].get("main")
}

fn is_method(kind: &Value) -> bool {
    ["query", "procedure", "subscription"]
        .iter()
        .any(|method| kind == method)
}

/// One line for each method, under the errors it shares with its neighbours.
fn methods(contracts: &[&Contract]) -> Vec<String> {
    let mut by_errors: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for contract in contracts {
        let main = main(contract).expect("a method has a `main`");
        let mut notes = Vec::new();
        let mut body = |name: &str| {
            let body = main.get(name)?;
            Some(match body.get("schema") {
                Some(schema) => type_text(schema, &mut notes),
                // A byte body is stated by its encoding alone.
                None => format!("Bytes<{}>", body["encoding"].as_str().unwrap_or("?")),
            })
        };
        let input = body("input");
        let output = body("output")
            .or_else(|| Some(format!("stream {}", body("message")?)))
            .unwrap_or_else(|| "()".to_owned());
        let parameters = main.get("parameters").map(|parameters| {
            let fields = fields(parameters, None);
            members_text(fields, &mut notes)
        });
        let arguments: Vec<_> = parameters
            .filter(|parameters| !parameters.is_empty())
            .into_iter()
            .chain(input)
            .collect();
        notes.insert(0, items::describe(&items::items(&contract.surface())[""]));
        let line = format!(
            "{} {}({}) -> {output}; // {}",
            main["type"].as_str().expect("a method states its kind"),
            contract.nsid(),
            arguments.join(", "),
            notes.join("; "),
        );
        let errors: Vec<_> = main["errors"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|error| error["name"].as_str())
            .collect();
        by_errors.entry(errors.join(", ")).or_default().push(line);
    }
    by_errors
        .into_iter()
        .map(|(errors, lines)| match errors.as_str() {
            "" => lines.join("\n"),
            _ => format!("// Errors: {errors}\n{}", lines.join("\n")),
        })
        .collect()
}

/// A definition's name and its text.
type Named = (String, String);

/// Each datum as its struct, under its NSID and stability, and the structs alone.
fn datums(contracts: &[&Contract]) -> (Vec<String>, BTreeSet<Named>) {
    let mut structs = BTreeSet::new();
    let blocks = contracts
        .iter()
        .map(|contract| {
            let nsid = contract.nsid();
            let stability = items::describe(&items::items(&contract.surface())[""]);
            let text = match main(contract) {
                Some(main) => {
                    let name = root_name(contract)
                        .or_else(|| nsid.rsplit('.').next())
                        .expect("an NSID has a last segment");
                    let text = definition(name, main, sidecar_definition(contract, name));
                    structs.insert((name.to_owned(), text.clone()));
                    text
                }
                // A file of definitions that other files name.
                None => {
                    let texts: Vec<_> = carried(contract).map(|(_, text)| text).collect();
                    structs.extend(carried(contract));
                    texts.join("\n")
                }
            };
            format!("// {nsid}, {stability}\n{text}")
        })
        .collect();
    (blocks, structs)
}

/// The Rust name of a datum's type, which only a sidecar keeps.
fn root_name(contract: &Contract) -> Option<&str> {
    contract.sidecar.as_ref()?["$ref"]
        .as_str()?
        .rsplit('/')
        .next()
}

fn sidecar_definition<'a>(contract: &'a Contract, name: &str) -> Option<&'a Value> {
    contract.sidecar.as_ref()?["$defs"].get(name)
}

/// The definitions a file carries besides its own: a copy of every type it reaches. Files share
/// most of them, and two types may share a name, so callers compare the texts.
fn carried(contract: &Contract) -> impl Iterator<Item = Named> {
    let in_lexicon = contract.lexicon["defs"].as_object();
    // A type that only a map's values name is in no Lexicon.
    let in_sidecar = contract
        .sidecar
        .as_ref()
        .and_then(|sidecar| sidecar["$defs"].as_object())
        .into_iter()
        .flatten()
        .filter(move |(name, _)| {
            root_name(contract) != Some(name)
                && in_lexicon.is_none_or(|definitions| !definitions.contains_key(*name))
        });
    in_lexicon
        .into_iter()
        .flatten()
        .filter(|(name, _)| *name != "main")
        .chain(in_sidecar)
        .map(|(name, schema)| {
            let text = definition(name, schema, sidecar_definition(contract, name));
            (name.clone(), text)
        })
}

fn definition(name: &str, schema: &Value, sidecar: Option<&Value>) -> String {
    if schema["type"] != "object" {
        let mut notes = Vec::new();
        let text = type_text(schema, &mut notes);
        return format!("type {name} = {text};{}", comment(&notes));
    }
    let mut lines = vec![format!("struct {name} {{")];
    for (field, notes) in fields(schema, sidecar) {
        lines.push(format!("    {field},{}", comment(&notes)));
    }
    if lines.len() == 1 {
        return format!("struct {name} {{}}");
    }
    lines.push("}".to_owned());
    lines.join("\n")
}

fn comment(notes: &[String]) -> String {
    if notes.is_empty() {
        String::new()
    } else {
        format!(" // {}", notes.join("; "))
    }
}

/// Each member of an object or `params` definition, as `name: Type` with its notes. `sidecar` states
/// the same object.
fn fields(schema: &Value, sidecar: Option<&Value>) -> Vec<(String, Vec<String>)> {
    let named = |keyword: &str, name: &str| {
        schema[keyword]
            .as_array()
            .is_some_and(|names| names.iter().any(|other| other == name))
    };
    let properties = schema["properties"].as_object();
    properties
        .into_iter()
        .flatten()
        .map(|(name, property)| {
            let mut notes = Vec::new();
            let sidecar = sidecar.and_then(|sidecar| sidecar["properties"].get(name));
            let mut text = match sidecar {
                Some(sidecar) if property["type"] == "unknown" => type_text(sidecar, &mut notes),
                _ => {
                    let text = type_text(property, &mut notes);
                    let storage = sidecar.and_then(|sidecar| sidecar.get("x-automerge"));
                    notes.extend(storage.map(|storage| format!("x-automerge {storage}")));
                    text
                }
            };
            if named("nullable", name) {
                text = format!("Option<{text}>");
            }
            if let Some(sidecar) = sidecar.and_then(Value::as_object) {
                let declared = Declared::read(sidecar).expect("the projection read it before");
                if declared.is_stable() {
                    notes.push(items::describe(&declared));
                }
            }
            let optional = if named("required", name) { "" } else { "?" };
            (format!("{name}{optional}: {text}"), notes)
        })
        .collect()
}

/// Members on one line. Each note names the member it is about.
fn members_text(fields: Vec<(String, Vec<String>)>, notes: &mut Vec<String>) -> String {
    let members = fields.into_iter().map(|(field, field_notes)| {
        let name = field.split([':', '?']).next().expect("a split has a first");
        notes.extend(field_notes.iter().map(|note| format!("{name} {note}")));
        field
    });
    members.collect::<Vec<_>>().join(", ")
}

/// The type at one position, stated by a Lexicon or by JSON Schema. What the type cannot say goes
/// to `notes`.
fn type_text(schema: &Value, notes: &mut Vec<String>) -> String {
    let Some(object) = schema.as_object() else {
        return schema.to_string();
    };
    let mut rest = object.clone();
    // Neither a comment, nor what a reader fills in for an absent member, is part of the shape.
    for keyword in ["description", "default"] {
        rest.remove(keyword);
    }
    let mut take = |keyword: &str| rest.remove(keyword);
    let (kind, nullable) = match take("type") {
        // JSON Schema's `Option`.
        Some(Value::Array(kinds)) => {
            let kind = kinds.iter().find(|kind| *kind != "null").cloned();
            (kind, kinds.iter().any(|kind| kind == "null"))
        }
        kind => (kind, false),
    };
    let text = match kind.as_ref().and_then(Value::as_str) {
        Some("string") => match (take("enum"), take("knownValues")) {
            (Some(values), _) => alternatives(&values),
            (None, Some(values)) => format!("{} | String", alternatives(&values)),
            (None, None) => "String".to_owned(),
        },
        Some("boolean") => "bool".to_owned(),
        Some("bytes") => "Bytes".to_owned(),
        Some("integer") => integer_text(&mut rest),
        Some("array") => {
            let items = take("items").unwrap_or_default();
            let mut item_notes = Vec::new();
            let item = type_text(&items, &mut item_notes);
            notes.extend(item_notes.into_iter().map(|note| format!("each {note}")));
            match (rest.get("minLength"), rest.get("maxLength")) {
                (Some(least), Some(most)) if least == most => {
                    let text = format!("[{item}; {most}]");
                    rest.remove("minLength");
                    rest.remove("maxLength");
                    text
                }
                _ => format!("Vec<{item}>"),
            }
        }
        Some("ref") => reference(&take("ref").unwrap_or_default()),
        Some("union") => {
            let refs = take("refs").unwrap_or_default();
            let closed = take("closed") == Some(Value::Bool(true));
            let refs = refs.as_array().into_iter().flatten().map(reference);
            let unknown = (!closed).then(|| "unknown".to_owned());
            refs.chain(unknown).collect::<Vec<_>>().join(" | ")
        }
        Some("object") => {
            for keyword in ["properties", "required", "nullable"] {
                take(keyword);
            }
            let others = take("additionalProperties");
            // The pattern is what a key looks like, which stays a note.
            let by_pattern = rest.get("patternProperties").and_then(Value::as_object);
            let by_pattern = by_pattern.and_then(|patterns| {
                let (pattern, values) = patterns.iter().next().filter(|_| patterns.len() == 1)?;
                notes.push(format!("key {pattern}"));
                Some(values.clone())
            });
            if by_pattern.is_some() {
                rest.remove("patternProperties");
            }
            let values = by_pattern.or(others.filter(Value::is_object));
            if let Some(values) = values {
                let mut value_notes = Vec::new();
                let value = type_text(&values, &mut value_notes);
                notes.extend(value_notes.into_iter().map(|note| format!("each {note}")));
                format!("Map<String, {value}>")
            } else if object.contains_key("properties") {
                let members = members_text(fields(schema, None), notes);
                format!("{{ {members} }}")
            } else {
                "Map<String, unknown>".to_owned()
            }
        }
        Some(other) => other.to_owned(),
        None => match (take("$ref"), take("x-lexicon-ref")) {
            (Some(target), _) => reference(&target),
            (None, Some(target)) => reference(&target),
            (None, None) => choice_text(take("anyOf").or_else(|| take("oneOf")), notes),
        },
    };
    notes.extend(rest.iter().map(|(keyword, value)| match value {
        Value::String(value) => format!("{keyword} {value}"),
        value => format!("{keyword} {value}"),
    }));
    if nullable {
        format!("Option<{text}>")
    } else {
        text
    }
}

/// JSON Schema's union. A member that is another datum is named by its NSID, and its own Lexicon
/// states it.
fn choice_text(members: Option<Value>, notes: &mut Vec<String>) -> String {
    let Some(Value::Array(members)) = members else {
        return "unknown".to_owned();
    };
    let nullable = members.iter().any(|member| member["type"] == "null");
    let text = members
        .iter()
        .filter(|member| member["type"] != "null")
        .map(|member| match member.get("x-lexicon-id") {
            Some(nsid) => reference(nsid),
            // The rest of an open union: an object whose `$type` is none of the others.
            None if !member["properties"]["$type"]["not"].is_null() => "unknown".to_owned(),
            None => type_text(member, notes),
        })
        .collect::<Vec<_>>()
        .join(" | ");
    if nullable {
        format!("Option<{text}>")
    } else {
        text
    }
}

/// The Rust integer whose range the bounds are; other bounds stay in `rest`.
fn integer_text(rest: &mut Map<String, Value>) -> String {
    let bound = |keyword: &str| rest.get(keyword).and_then(Value::as_i64);
    let name = match (bound("minimum"), bound("maximum")) {
        (Some(0), Some(255)) => "u8",
        (Some(0), Some(65_535)) => "u16",
        (Some(0), Some(4_294_967_295)) => "u32",
        (Some(0), None) => "u64",
        (Some(-2_147_483_648), Some(2_147_483_647)) => "i32",
        _ => return "i64".to_owned(),
    };
    rest.remove("minimum");
    rest.remove("maximum");
    name.to_owned()
}

fn alternatives(values: &Value) -> String {
    let values = values.as_array().into_iter().flatten();
    values.map(Value::to_string).collect::<Vec<_>>().join(" | ")
}

fn reference(target: &Value) -> String {
    let target = target.as_str().unwrap_or("?");
    let local = target
        .strip_prefix("#/$defs/")
        .or_else(|| target.strip_prefix('#'));
    local.unwrap_or(target).to_owned()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn contract(lexicon: Value, sidecar: Option<Value>) -> Contract {
        Contract { lexicon, sidecar }
    }

    #[test]
    fn methods_are_grouped_by_their_errors_and_state_both_kinds_of_body() {
        let error = json!([{"name": "Denied"}]);
        let list = json!({"lexicon": 1, "id": "x.list", "defs": {
            "main": {
                "type": "query",
                "parameters": {"type": "params", "required": ["limit"], "properties": {
                    "after": {"type": "string", "maxLength": 9},
                    "limit": {"type": "integer", "minimum": 0}
                }},
                "output": {"encoding": "application/json", "schema": {"type": "ref", "ref": "#Page"}},
                "errors": error
            },
            "Page": {"type": "object", "required": ["rows"], "nullable": ["next"], "properties": {
                "next": {"type": "string"},
                "rows": {"type": "array", "items": {"type": "string", "maxLength": 64}, "maxLength": 2}
            }}
        }});
        let put = json!({"lexicon": 1, "id": "x.put", "defs": {"main": {
            "type": "procedure", "input": {"encoding": "*/*"}, "errors": error
        }}});
        let watch = json!({"lexicon": 1, "id": "x.watch", "defs": {"main": {
            "type": "subscription",
            "message": {"schema": {"type": "union", "refs": ["x.note", "#Gone"]}}
        }}});
        let text = sections(&[list, put, watch].map(|lexicon| contract(lexicon, None)));
        let expected = r#"
## Methods

```rust
subscription x.watch() -> stream x.note | Gone | unknown; // unstable

// Errors: Denied
query x.list(after?: String, limit: u64) -> Page; // unstable; after maxLength 9
procedure x.put(Bytes<*/*>) -> (); // unstable

struct Page {
    next?: Option<String>,
    rows: Vec<String>, // each maxLength 64; maxLength 2
}
```
"#;
        assert_eq!(text, expected);
    }

    /// The sidecar supplies the map the Lexicon cannot state, the types only that map names, and
    /// the Rust name; a type that is itself a datum of the crate is listed once.
    #[test]
    fn a_datum_reads_its_maps_from_the_sidecar() {
        let inner = json!({"type": "object", "properties": {"open": {"type": "boolean"}}});
        let outer = json!({"lexicon": 1, "id": "x.outer", "defs": {
            "main": {"type": "object", "required": ["by"], "properties": {
                "body": {"type": "string"},
                "by": {"type": "unknown"},
                "inner": {"type": "ref", "ref": "#Inner"}
            }},
            "Inner": inner
        }});
        let sidecar = json!({"$ref": "#/$defs/OuterRow", "$defs": {
            "OuterRow": {"type": "object", "properties": {
                "body": {"type": "string", "x-automerge": "text"},
                "by": {"type": "object", "patternProperties": {"^u": {"anyOf": [
                    {"x-lexicon-id": "x.note"}, {"$ref": "#/$defs/Only"}, {"type": "null"},
                    {"type": "object", "properties": {"$type": {"not": {"enum": ["x.note"]}}}}
                ]}}}
            }},
            "Only": {"type": "object", "properties": {"n": {"type": ["integer", "null"], "minimum": 0}}},
            "Inner": inner
        }});
        let datum = json!({"lexicon": 1, "id": "x.inner", "defs": {"main": inner}});
        let named = json!({"$ref": "#/$defs/Inner", "$defs": {"Inner": inner}});
        let text = sections(&[contract(datum, Some(named)), contract(outer, Some(sidecar))]);
        let expected = r#"
## Datums

```rust
// x.inner, unstable
struct Inner {
    open?: bool,
}

// x.outer, unstable
struct OuterRow {
    body?: String, // x-automerge "text"
    by: Map<String, Option<x.note | Only | unknown>>, // key ^u
    inner?: Inner,
}

struct Only {
    n?: Option<u64>,
}
```
"#;
        assert_eq!(text, expected);
    }

    #[test]
    fn a_datum_stable_on_its_sidecar_definition_renders_since() {
        let inner =
            json!({"type": "object", "x-since": 1, "properties": {"open": {"type": "boolean"}}});
        let datum = json!({"lexicon": 1, "id": "x.inner", "revision": 1, "defs": {"main": inner}});
        let named = json!({"$ref": "#/$defs/Inner", "$defs": {"Inner": inner}});
        let text = sections(&[contract(datum, Some(named))]);
        assert!(text.contains("// x.inner, since 1"), "{text}");
    }

    #[test]
    fn a_keyword_without_a_spelling_is_printed() {
        let mut notes = Vec::new();
        let schema =
            json!({"type": "array", "items": {"type": "string", "format": "nsid"}, "maxLength": 3});
        assert_eq!(type_text(&schema, &mut notes), "Vec<String>");
        assert_eq!(notes, ["each format nsid", "maxLength 3"]);
    }
}
