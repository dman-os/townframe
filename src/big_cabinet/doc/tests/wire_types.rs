//! The limits of the wire types, and the tags they serialize with.

use crate::doc::*;

utils_rs::table_tests! {
    command_id_bounds,
    (input, valid),
    {
        let expected = if valid { Ok(CommandId::try_from(input.clone()).expect("valid command")) } else { Err(DocsError::InvalidCommand) };
        assert_eq!(CommandId::try_from(input.clone()), expected);
        let json = serde_json::to_string(&input).expect("serialize input");
        assert_eq!(
            serde_json::from_str::<CommandId>(&json).map_err(|error| error.classify()),
            expected.clone().map_err(|_| serde_json::error::Category::Data),
        );
        if let Ok(id) = expected {
            assert_eq!(id.as_str(), input);
            assert_eq!(id.to_string(), input);
            assert_eq!(serde_json::to_string(&id).expect("serialize command"), json);
        }
    }
}

command_id_bounds! {
    empty: (String::new(), false),
    single_byte: ("a".to_string(), true),
    below_max_bytes: ("x".repeat(CommandId::MAX_BYTES - 1), true),
    max_bytes: ("x".repeat(CommandId::MAX_BYTES), true),
    one_over_max: ("x".repeat(CommandId::MAX_BYTES + 1), false),
    multibyte_below_max: (format!("{}x", "é".repeat(CommandId::MAX_BYTES / 2 - 1)), true),
    multibyte_at_max: ("é".repeat(CommandId::MAX_BYTES / 2), true),
    multibyte_one_over_max: (format!("{}x", "é".repeat(CommandId::MAX_BYTES / 2)), false),
    whitespace_only: (" ".to_string(), true),
}

utils_rs::table_tests! {
    command_id_serde,
    (json, expected),
    {
        let expected: Option<String> = expected;
        let expected = expected.map(|input| CommandId::try_from(input).expect("valid command")).ok_or(serde_json::error::Category::Data);
        let actual = serde_json::from_str::<CommandId>(&json).map_err(|error| error.classify());
        assert_eq!(actual, expected);
        if let Ok(id) = actual {
            assert_eq!(serde_json::to_value(&id).expect("serialize command"), Json::String(id.to_string()));
        }
    }
}

command_id_serde! {
    escaped_multibyte_at_max: (format!("\"{}\"", "\\u00e9".repeat(CommandId::MAX_BYTES / 2)), Some("é".repeat(CommandId::MAX_BYTES / 2))),
    escaped_multibyte_one_over_max: (format!("\"{}x\"", "\\u00e9".repeat(CommandId::MAX_BYTES / 2)), None),
    escaped_surrogate_pairs_at_max: (format!("\"{}\"", "\\ud800\\udc00".repeat(CommandId::MAX_BYTES / 4)), Some("\u{10000}".repeat(CommandId::MAX_BYTES / 4))),
    escaped_surrogate_pairs_one_over_max: (format!("\"{}x\"", "\\ud800\\udc00".repeat(CommandId::MAX_BYTES / 4)), None),
    null_is_not_a_command: ("null".to_string(), None),
    number_is_not_a_command: ("42".to_string(), None),
    boolean_is_not_a_command: ("true".to_string(), None),
    array_is_not_a_command: ("[]".to_string(), None),
    object_is_not_a_command: ("{}".to_string(), None),
}

utils_rs::table_tests! {
    at_wire_tags,
    (at, expected),
    {
        let value = serde_json::to_value(&at).expect("serialize");
        assert_eq!(value, expected);
        let back: At = serde_json::from_value(value).expect("deserialize");
        assert_eq!(back, at);
    }
}

at_wire_tags! {
    current: (At::Current, serde_json::json!({"at": "current"})),
    heads: (At::Heads(vec![ChangeHash([1; 32])]), serde_json::json!({"at": "heads", "heads": [ChangeHash([1; 32])]})),
}

utils_rs::table_tests! {
    write_mode_wire_tags,
    (mode, expected),
    {
        let value = serde_json::to_value(&mode).expect("serialize");
        assert_eq!(value, expected);
        let back: WriteMode = serde_json::from_value(value).expect("deserialize");
        assert_eq!(back, mode);
    }
}

write_mode_wire_tags! {
    at_current: (WriteMode::AtCurrent, serde_json::json!({"mode": "atCurrent"})),
    if_document_unchanged: (
        WriteMode::IfDocUnchanged { heads: vec![ChangeHash([2; 32])] },
        serde_json::json!({"mode": "ifDocUnchanged", "heads": [ChangeHash([2; 32])]})
    ),
    if_datums_unchanged: (
        WriteMode::IfDatumsUnchanged { datums: BTreeMap::from([(DatumKey::from_text("note", "a").expect("datum key"), DatumVersion { heads: vec![ChangeHash([3; 32])], clock: 7 })]) },
        serde_json::json!({"mode": "ifDatumsUnchanged", "datums": {"note/a": {"heads": [ChangeHash([3; 32])], "clock": 7}}})
    ),
    at_heads: (
        WriteMode::AtHeads { heads: vec![ChangeHash([4; 32])] },
        serde_json::json!({"mode": "atHeads", "heads": [ChangeHash([4; 32])]})
    ),
}
