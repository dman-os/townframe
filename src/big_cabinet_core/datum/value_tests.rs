use indexmap::IndexMap;

use super::*;

#[test]
fn containers_require_every_nested_shape() {
    struct Undeclared;
    trait AmbiguousIfShape<A> {
        fn marker() {}
    }
    impl<T: ?Sized> AmbiguousIfShape<()> for T {}
    impl<T: DatumShape + ?Sized> AmbiguousIfShape<u8> for T {}

    let _ = <Undeclared as AmbiguousIfShape<_>>::marker;
    let _ = <Option<Vec<Undeclared>> as AmbiguousIfShape<_>>::marker;
    let _ = <Box<Undeclared> as AmbiguousIfShape<_>>::marker;
    let _ = <std::sync::Arc<Undeclared> as AmbiguousIfShape<_>>::marker;
    let _ = <std::rc::Rc<Undeclared> as AmbiguousIfShape<_>>::marker;
    let _ = <&Undeclared as AmbiguousIfShape<_>>::marker;
    let _ = <[Undeclared] as AmbiguousIfShape<_>>::marker;
    let _ = <[Undeclared; 2] as AmbiguousIfShape<_>>::marker;
    let _ = <std::collections::BTreeMap<String, Undeclared> as AmbiguousIfShape<_>>::marker;
    let _ = <std::collections::HashMap<Undeclared, String> as AmbiguousIfShape<_>>::marker;
    let _ = <IndexMap<String, Undeclared> as AmbiguousIfShape<_>>::marker;
    // Rust data model features with no Automerge or Lexicon counterpart are not datum shapes.
    let _ = <(String, u8) as AmbiguousIfShape<_>>::marker;
    let _ = <() as AmbiguousIfShape<_>>::marker;
    let _ = <char as AmbiguousIfShape<_>>::marker;
    let _ = <usize as AmbiguousIfShape<_>>::marker;
    let _ = <isize as AmbiguousIfShape<_>>::marker;
    let _ = <u128 as AmbiguousIfShape<_>>::marker;
    let _ = <i128 as AmbiguousIfShape<_>>::marker;

    fn declared<T: DatumShape + ?Sized>() {}
    declared::<Option<Vec<Box<str>>>>();
    declared::<std::collections::BTreeMap<String, Vec<crate::dmeta::ActorMetadata>>>();
    declared::<std::collections::HashMap<String, crate::dmeta::DatumMetadata>>();
    declared::<IndexMap<String, Vec<crate::DatumPin>>>();
    declared::<[crate::dmeta::DatumSignature; 2]>();
    declared::<&[crate::dmeta::InheritedWitness]>();
}

#[test]
fn object_schema_and_value_validation_cover_refs_unions_and_constraints() {
    let config_defs = json!({
        "main": {
            "type": "object",
            "required": ["name", "count", "enabled", "mode"],
            "nullable": ["note"],
            "properties": {
                "name": { "type": "string", "minLength": 1, "maxGraphemes": 4 },
                "count": { "type": "integer", "minimum": 1, "maximum": 10 },
                "enabled": { "type": "boolean", "const": true },
                "note": { "type": "string", "format": "nsid" },
                "tags": {
                    "type": "array",
                    "minLength": 1,
                    "maxLength": 2,
                    "items": { "type": "ref", "ref": "#tag" }
                },
                "mode": {
                    "type": "union",
                    "closed": true,
                    "refs": ["#fast", "org.example.shared"]
                },
                "openMode": {
                    "type": "union",
                    "refs": ["#fast"]
                },
                "secret": { "type": "bytes", "minLength": 1, "maxLength": 4 },
                "extra": { "type": "unknown" }
            }
        },
        "tag": {
            "type": "string",
            "enum": ["alpha", "beta"]
        },
        "fast": {
            "type": "object",
            "required": ["threads"],
            "properties": {
                "threads": { "type": "integer", "minimum": 1 }
            }
        }
    });
    let shared_defs = json!({
        "main": {
            "type": "object",
            "required": ["uri"],
            "properties": {
                "uri": { "type": "string", "format": "uri" }
            }
        }
    });
    let mut lexicons = BTreeMap::new();
    lexicons.insert(
        "org.example.config",
        config_defs.as_object().expect("config defs"),
    );
    lexicons.insert(
        "org.example.shared",
        shared_defs.as_object().expect("shared defs"),
    );

    validate_object_schema(&lexicons, "org.example.config", "config.schema").unwrap();
    validate_object_schema(&lexicons, "org.example.config#fast", "config.schema").unwrap();
    assert!(validate_object_schema(&lexicons, "org.example.config#tag", "config.schema").is_err());
    assert!(validate_object_schema(&lexicons, "#fast", "config.schema").is_err());

    let valid = json!({
        "name": "ok",
        "count": 5,
        "enabled": true,
        "note": null,
        "tags": ["alpha"],
        "mode": { "$type": "org.example.config#fast", "threads": 2 },
        "openMode": { "$type": "org.example.future#mode" },
        "secret": { "$bytes": "AQID" },
        "extra": { "nested": 1 }
    });
    validate_object_value(&lexicons, "org.example.config", &valid, "config.defaults").unwrap();

    for invalid_case in [
        json!({
            "name": "ok",
            "count": 5,
            "enabled": true,
            "mode": { "$type": "org.example.config#fast", "threads": 2 },
            "undeclared": "rejected"
        }),
        json!({
            "name": "too-many-graphemes",
            "count": 5,
            "enabled": true,
            "mode": { "$type": "org.example.config#fast", "threads": 2 }
        }),
        json!({
            "name": "ok",
            "count": 99,
            "enabled": true,
            "mode": { "$type": "org.example.config#fast", "threads": 2 }
        }),
        json!({
            "name": "ok",
            "count": null,
            "enabled": true,
            "mode": { "$type": "org.example.config#fast", "threads": 2 }
        }),
        json!({
            "name": "ok",
            "count": 5,
            "enabled": true,
            "mode": { "$type": "org.example.unknown", "threads": 2 }
        }),
        json!({
            "name": "ok",
            "count": 5,
            "enabled": true,
            "mode": { "$type": "org.example.config#fast", "threads": 2 },
            "float": 1.5
        }),
    ] {
        assert!(
            validate_object_value(
                &lexicons,
                "org.example.config",
                &invalid_case,
                "config.defaults"
            )
            .is_err(),
            "{invalid_case}"
        );
    }
}

#[test]
fn cyclic_object_references_are_rejected() {
    let defs = json!({
        "main": {
            "type": "object",
            "properties": {
                "next": { "type": "ref", "ref": "#other" }
            }
        },
        "other": {
            "type": "object",
            "properties": {
                "back": { "type": "ref", "ref": "#main" }
            }
        }
    });
    let mut lexicons = BTreeMap::new();
    lexicons.insert("org.example.cycle", defs.as_object().expect("defs"));
    let err = validate_object_schema(&lexicons, "org.example.cycle", "config.schema")
        .expect_err("cycle rejected");
    assert!(err.reason.contains("cyclic"), "{err}");
}
