//! What a drawer, a document or a person is called, and any other text that carries its media type
//! ([ADR](../../docs/adrs/2026-12-28-a-core-text-datum-titles-documents-and-drawers.md)).
//!
//! The slot says what a text is for: [`TITLE`] and [`DESCRIPTION`] belong to the document they sit
//! in, and [`MAIN`] is its body. A system that shares a document with others keeps its own under
//! `<system>.title`, and never writes the bare slots unless it is editing the document's own title.

use serde::Deserialize;
use serde::Serialize;

/// The slot of the document's own title.
pub const TITLE: &str = "title";
/// The slot of the document's own description.
pub const DESCRIPTION: &str = "description";
/// The slot of the document's body.
pub const MAIN: &str = "main";

/// The media type a title or a plain note is written with.
pub const PLAIN: &str = "text/plain";

/// `org.example.daybook.text`: a text and how to read it.
///
/// `value` is stored as a collaborative text, so two people editing one title both keep their
/// edits. Here it is only the string: writing it stores the difference from what the document
/// holds.
#[macros::datum(authority = "org.example.daybook", name = "text")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextDatum {
    /// The media type, such as `text/plain`, `text/markdown` or `text/html`. A reader that does not
    /// know it shows `value` as it is, and an editor leaves it unchanged.
    pub mime: String,
    #[cfg_attr(feature = "schemars", schemars(with = "crate::datum::Text"))]
    pub value: String,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

impl TextDatum {
    pub fn plain(value: impl Into<String>) -> Self {
        Self {
            mime: PLAIN.into(),
            value: value.into(),
            extra: Default::default(),
        }
    }
}

#[cfg(all(test, feature = "schemars"))]
mod tests {
    use automerge::Automerge;
    use automerge::ROOT;
    use serde_json::Value;
    use serde_json::json;

    use super::*;
    use crate::datum::Bundle;
    use crate::datum::CompiledSchema;
    use crate::datum::DatumMember;
    use crate::datum::hydrate_value;
    use crate::datum::reconcile_json_atomic;

    fn admitted() -> CompiledSchema {
        let bundle = Bundle::new(&crate::UNIVERSE, Vec::new());
        let published = bundle.lexicons().unwrap();
        let (text, others): (Vec<_>, Vec<_>) =
            published.iter().partition(|file| file.id == TextDatum::ID);
        let carried: Vec<&Value> = others
            .into_iter()
            .map(|file| &file.file)
            .chain(crate::reference::node_type_libraries())
            .collect();
        bundle
            .validate_lexicon(TextDatum::ID, &text[0].file, &carried)
            .unwrap()
    }

    fn write(doc: &mut Automerge, schema: &CompiledSchema, stated: Value) {
        reconcile_json_atomic(doc.transaction(), schema, &ROOT, "title".into(), stated)
            .unwrap()
            .commit();
    }

    fn read(doc: &Automerge, schema: &CompiledSchema) -> Value {
        hydrate_value(doc, &ROOT, "title".into(), schema).unwrap()
    }

    #[test]
    fn unknown_fields_and_media_types_survive_storage() {
        assert_eq!(TextDatum::ID, "org.example.daybook.text");
        let schema = admitted();
        for wire in [
            json!({"$type": TextDatum::ID, "mime": "text/plain", "value": "Kitchen remodel"}),
            json!({
                "$type": TextDatum::ID, "mime": "application/x-later", "value": "",
                "language": "am", "nested": {"kept": [1, 2]}
            }),
        ] {
            let mut doc = Automerge::new();
            write(&mut doc, &schema, wire.clone());
            assert_eq!(read(&doc, &schema), wire);

            let mut stated = wire.as_object().unwrap().clone();
            stated.remove("$type");
            let text: TextDatum = serde_json::from_value(stated.clone().into()).unwrap();
            assert_eq!(serde_json::to_value(text).unwrap(), Value::from(stated));
        }
        assert!(serde_json::from_value::<TextDatum>(json!({"value": "no media type"})).is_err());
    }

    #[test]
    fn concurrent_edits_of_one_title_both_survive() {
        let schema = admitted();
        let stated = |value: &str| {
            let mut stated = serde_json::to_value(TextDatum::plain(value)).unwrap();
            stated["$type"] = json!(TextDatum::ID);
            stated
        };
        let mut ours = Automerge::new();
        write(&mut ours, &schema, stated("Kitchen"));
        let mut theirs = ours.fork();
        write(&mut ours, &schema, stated("Old Kitchen"));
        write(&mut theirs, &schema, stated("Kitchen remodel"));
        ours.merge(&mut theirs).unwrap();
        assert_eq!(read(&ours, &schema), stated("Old Kitchen remodel"));
    }
}
