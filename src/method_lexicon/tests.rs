use method_core::schema::MethodSchema;
use serde_json::Value;
use serde_json::json;

use super::lexicon;

/// Every built-in method: its NSID with the result of assembling its Lexicon.
fn every_builtin() -> Vec<(&'static str, Result<Value, super::MethodLexiconError>)> {
    let mut all: Vec<_> = super::builtin_methods()
        .map(|(nsid, assemble)| (nsid, assemble()))
        .collect();
    all.sort_by_key(|(nsid, _)| *nsid);
    all
}

#[test]
fn every_builtin_method_publishes_a_lexicon_that_passes_the_frame_check() {
    let all = every_builtin();
    let mut nsids: Vec<_> = all.iter().map(|(nsid, _)| *nsid).collect();
    nsids.dedup();
    assert_eq!(nsids.len(), all.len(), "an NSID is listed twice");

    let failures: Vec<_> = all
        .iter()
        .filter_map(|(nsid, result)| {
            result
                .as_ref()
                .err()
                .map(|error| format!("{nsid}: {error}"))
        })
        .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Review the methods, not every datum a node can store. In particular a stored invitation can
/// contain routing data without putting it in a reply. Walk the source schemas because Lexicon
/// projection flattens variants and publishes only the names and descriptions of errors. Keep
/// separate paths to the same type, but stop cycles on the current path.
#[test]
fn cabinet_application_boundary() {
    use std::collections::BTreeSet;

    fn walk(
        schema: &Value,
        definitions: &serde_json::Map<String, Value>,
        path: &str,
        active: &mut BTreeSet<String>,
        found: &mut BTreeSet<String>,
    ) {
        if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
            let name = reference
                .strip_prefix("#/$defs/")
                .expect("local method definition");
            if active.insert(name.to_owned()) {
                walk(&definitions[name], definitions, path, active, found);
                active.remove(name);
            }
        }
        for (field, child) in schema
            .get("properties")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
        {
            let at = format!("{path}.{field}");
            let lower = field.to_ascii_lowercase();
            if [
                "descriptor",
                "realm",
                "proxy",
                "group",
                "keyline",
                "hive",
                "certificate",
                "steward",
                "mother",
                "credential",
                "authorization",
                "capability",
                "signingkey",
                "invitedoc",
                "biddoc",
                "createdby",
                "decidedby",
            ]
            .iter()
            .any(|term| lower.contains(term))
            {
                found.insert(at.clone());
            }
            walk(child, definitions, &at, active, found);
        }
        for key in [
            "items",
            "additionalProperties",
            "oneOf",
            "allOf",
            "anyOf",
            "prefixItems",
        ] {
            match schema.get(key) {
                Some(Value::Array(variants)) => {
                    for variant in variants {
                        walk(variant, definitions, path, active, found);
                    }
                }
                Some(child) => walk(child, definitions, path, active, found),
                None => {}
            }
        }
    }

    let mut surface = BTreeSet::new();
    for (method, owner, assemble, schemas) in super::builtin_list() {
        if *owner != "big_cabinet_core" {
            continue;
        }
        let name = method.nsid.strip_prefix("org.example.daybook.").unwrap();
        let schema = schemas();
        for (position, root) in [
            ("request", schema.request),
            ("output", schema.output),
            ("error", schema.error),
        ] {
            walk(
                &serde_json::to_value(root).unwrap(),
                &schema.definitions,
                &format!("{name} {position}"),
                &mut BTreeSet::new(),
                &mut surface,
            );
        }
        let errors = assemble().unwrap()["defs"]["main"]["errors"]
            .to_string()
            .to_ascii_lowercase();
        for term in [
            "descriptor",
            "realm",
            "proxy",
            "keyline",
            "hive",
            "mother",
            "certificate",
        ] {
            assert!(
                !errors.contains(term),
                "{name} publishes {term} in its errors"
            );
        }
    }
    // Shrink this inventory as each slice moves to invocation binding and logical IDs. A
    // capability being administered is an operand; a second credential on a read is not.
    assert!(
        !surface.is_empty(),
        "expected the authority administration operands"
    );
    insta::assert_snapshot!(surface.into_iter().collect::<Vec<_>>().join("\n"));
}

fn lexicon_of<M: MethodSchema>() -> Value {
    lexicon::<M>().expect("the method publishes a Lexicon")
}

#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct DatumReferenceRequest {
    reference: big_cabinet_core::DatumReference,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct DatumReferenceOutput {
    accepted: bool,
}

method_core::methods! {
    error = big_cabinet_core::doc::DocsError, nsid_prefix = "org.example.test.";
    DatumReferenceRequest => DatumReferenceOutput, procedure, "reference";
}

impl method_core::schema::MethodSchema for DatumReferenceRequest {
    fn schemas() -> method_core::schema::MethodSchemas {
        method_core::schema::collect::<Self, DatumReferenceOutput, big_cabinet_core::doc::DocsError>(
        )
    }
}

#[test]
fn a_method_input_with_a_datum_reference_rejects_a_number() {
    let file = lexicon_of::<DatumReferenceRequest>();
    let contract = super::MethodContract::compile(&file, &[]).unwrap();

    assert!(contract.check_request(&json!({"reference": 123})).is_err());
}

#[test]
fn a_query_states_its_request_as_parameters() {
    insta::assert_json_snapshot!(lexicon_of::<big_cabinet_core::doc::GetDocAvailability>());
}

/// A byte body (ADR 042 §1) is stated by its encoding alone, `*/*` for any media type, and the
/// method keeps JSON parameters: a procedure with a byte input states them as `parameters`, so
/// dispatch checks those, as it does for a query.
#[test]
fn a_byte_body_is_stated_by_its_encoding_and_its_parameters_stay_json() {
    let put = lexicon_of::<big_blobs_core::PutBlob>();
    let main = &put["defs"]["main"];
    assert_eq!(main["type"], "procedure");
    assert_eq!(main["input"], json!({ "encoding": "*/*" }));
    assert_eq!(main["output"]["encoding"], "application/json");
    assert!(main["parameters"]["properties"]["capability"].is_object());
    let contract = super::MethodContract::compile(&put, &[]).unwrap();
    assert!(
        contract.check_request(&json!({})).is_err(),
        "the parameters are what is checked, and `capability` is required"
    );

    let read = lexicon_of::<big_blobs_core::ReadBlob>();
    let main = &read["defs"]["main"];
    assert_eq!(main["type"], "query");
    assert_eq!(main["output"], json!({ "encoding": "*/*" }));
    for name in ["capability", "blobId"] {
        assert!(main["parameters"]["properties"][name].is_object(), "{name}");
    }
}

#[test]
fn a_subscription_states_its_event_as_the_message() {
    insta::assert_json_snapshot!(lexicon_of::<big_cabinet_core::doc::ObserveDocAvailability>());
}

#[test]
fn a_method_with_no_result_states_no_output_and_lists_its_errors() {
    let file = lexicon_of::<big_cabinet_core::drawer::service::DismissDrawer>();
    let main = &file["defs"]["main"];
    assert!(main.get("output").is_none());
    let names: Vec<&str> = main["errors"]
        .as_array()
        .expect("the error enum's variants are listed")
        .iter()
        .map(|error| error["name"].as_str().expect("a name"))
        .collect();
    assert!(names.contains(&"Denied"), "{names:?}");
    assert!(
        !names.contains(&"Context"),
        "ContextError is a common error, not a per-method entry: {names:?}"
    );
}

/// The name a method's error envelope carries, checked against the `errors` its Lexicon declares.
fn envelope_error_is_declared<M: MethodSchema>(error: M::Error) {
    let envelope = serde_json::to_value(service_core_rs::xrpc::domain_error_envelope(&error))
        .expect("an envelope serializes");
    let name = envelope["error"]
        .as_str()
        .expect("the envelope names its error");
    let file = lexicon_of::<M>();
    let declared: Vec<&str> = file["defs"]["main"]["errors"]
        .as_array()
        .expect("the method lists its errors")
        .iter()
        .map(|error| error["name"].as_str().expect("a name"))
        .collect();
    assert!(
        declared.contains(&name),
        "{}: the envelope names `{name}`, the Lexicon declares {declared:?}",
        M::XRPC.nsid
    );
    assert_eq!(envelope["message"], error.to_string());
}

#[test]
fn an_error_envelope_names_a_variant_its_methods_lexicon_declares() {
    use big_blobs_core::protocol as blobs;
    use big_cabinet_core::doc as docs;
    use big_cabinet_core::drawer::service as drawers;
    use big_nodule_core::protocol as nodules;
    envelope_error_is_declared::<docs::ReadDatums>(docs::DocsError::Denied);
    envelope_error_is_declared::<docs::WriteDatums>(docs::DocsError::Access("no".to_owned()));
    envelope_error_is_declared::<drawers::ListDrawers>(drawers::DrawersError::Denied);
    envelope_error_is_declared::<drawers::AddEntry>(drawers::DrawersError::Failed);
    envelope_error_is_declared::<drawers::IssueInvite>(drawers::DrawersError::HostingUnavailable);
    envelope_error_is_declared::<blobs::ReadBlob>(blobs::BlobsError::NotFound);
    envelope_error_is_declared::<nodules::ListNodules>(nodules::NodulesError::Denied);
}

#[test]
fn a_common_error_is_named_as_dispatch_names_its_refusals() {
    use big_cabinet_core::doc::DocsError;
    use method_core::ContextError;
    for (error, name) in [
        (ContextError::DeadlineExceeded, "DeadlineExceeded"),
        (ContextError::Unauthenticated, "Unauthenticated"),
        (
            ContextError::CancellationCapacityExceeded { limit: 3 },
            "CancellationCapacityExceeded",
        ),
    ] {
        let envelope = service_core_rs::xrpc::domain_error_envelope(&DocsError::Context(error));
        assert_eq!(serde_json::to_value(envelope).unwrap()["error"], name);
    }
}

/// The wire names a method error by the variant that wraps `ContextError`
/// (`service_core_rs::xrpc::error_name` looks for the key `Context`), while the Lexicon finds
/// that variant by its `ContextError` payload. Each built-in error enum must therefore call
/// its context variant exactly `Context`. The enums are only reachable through their
/// schemars output here, so the check reads the schema's externally tagged branches.
#[test]
fn every_builtin_error_enum_names_its_context_variant_context() {
    let mut failures = Vec::new();
    for (method, _, _, schemas) in super::builtin_list() {
        let nsid = method.nsid;
        let schemas = schemas();
        let error = serde_json::to_value(&schemas.error).unwrap();
        let branches = super::resolve(&error, &schemas.definitions)["oneOf"]
            .as_array()
            .unwrap_or_else(|| panic!("{nsid}: the error is not an enum"))
            .clone();
        let carriers: Vec<&str> = branches
            .iter()
            .filter_map(|branch| branch.get("properties")?.as_object())
            .flatten()
            .filter(|(_, payload)| payload.get("$ref") == Some(&json!("#/$defs/ContextError")))
            .map(|(name, _)| name.as_str())
            .collect();
        if carriers != ["Context"] {
            failures.push(format!(
                "{nsid}: the ContextError carriers are {carriers:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

const POSITIONS: [super::Position; 4] = [
    super::Position::Input,
    super::Position::Output,
    super::Position::Message,
    super::Position::Parameters,
];

#[test]
fn every_builtin_methods_positions_compile_to_validators() {
    let mut failures = Vec::new();
    for (nsid, file) in every_builtin() {
        let file = file.expect("the method publishes a Lexicon");
        for position in POSITIONS {
            if let Err(error) = super::position_validator(&file, &[], position) {
                failures.push(format!("{nsid} {position:?}: {error}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The body a method takes: a procedure's JSON input, else its parameters (a query's, or a
/// procedure whose body is bytes, which states only the body's encoding).
fn request_position(file: &Value) -> super::Position {
    if file["defs"]["main"]["input"].get("schema").is_some() {
        super::Position::Input
    } else {
        super::Position::Parameters
    }
}

/// Every built-in: a non-object request is refused, and a query refuses an empty object exactly
/// when it declares a required parameter.
#[test]
fn every_builtin_methods_request_refuses_what_is_not_its_shape() {
    for (nsid, file) in every_builtin() {
        let file = file.unwrap();
        if file["defs"]["main"]["type"] == "subscription"
            && file["defs"]["main"].get("parameters").is_none()
        {
            continue;
        }
        let position = request_position(&file);
        let validator = super::position_validator(&file, &[], position)
            .unwrap()
            .unwrap_or_else(|| panic!("{nsid} states a request"));
        assert!(
            !validator.violations(&json!(7)).is_empty(),
            "{nsid}: a number is not a request"
        );
        if position == super::Position::Parameters {
            let required = file["defs"]["main"]["parameters"]["required"]
                .as_array()
                .is_some_and(|names| !names.is_empty());
            assert_eq!(
                validator.violations(&json!({})).is_empty(),
                !required,
                "{nsid}: `{{}}` is a query exactly when nothing is required"
            );
        }
    }
}

/// A well-formed request per method, built the way a client writes it. Each is accepted as
/// written, refused with `capability` the wrong type, and refused without it.
fn valid_requests() -> Vec<(&'static str, Value)> {
    let cap =
        serde_json::to_value(big_cabinet_core::authority::CapId::from_bytes([1; 16])).unwrap();
    let doc = json!("z11111111111111111111111111111111");
    let cmd = json!("c1");
    let at = serde_json::to_value(big_cabinet_core::doc::At::Current).unwrap();
    vec![
        (
            "org.example.daybook.docs.getDocAvailability",
            json!({"capability": cap, "docId": doc}),
        ),
        (
            "org.example.daybook.docs.observeDocAvailability",
            json!({"capability": cap, "docId": doc}),
        ),
        (
            "org.example.daybook.docs.listDatums",
            json!({"capability": cap, "docId": doc, "at": at}),
        ),
        (
            "org.example.daybook.docs.readDatums",
            json!({"capability": cap, "docId": doc, "at": at}),
        ),
        (
            "org.example.daybook.docs.mergeDoc",
            json!({"capability": cap, "drawer": doc, "sourceId": doc, "targetId": doc, "at": at}),
        ),
        (
            "org.example.daybook.docs.branchDoc",
            json!({"drawer": doc, "command": cmd, "docId": doc, "at": at, "path": "p"}),
        ),
        (
            "org.example.daybook.docs.createDoc",
            json!({"drawer": doc, "command": cmd, "datums": {}}),
        ),
        (
            "org.example.daybook.drawers.mintHostCapability",
            json!({"rights": ["use"], "scope": {"drawers": {}, "create": true}}),
        ),
        (
            "org.example.daybook.drawers.prepareAdmission",
            json!({"drawer": {"drawer": doc, "descriptor": doc}}),
        ),
        (
            "org.example.daybook.drawers.dismissDrawer",
            json!({"capability": cap, "drawer": doc}),
        ),
        (
            "org.example.daybook.drawers.createDrawer",
            json!({"command": cmd}),
        ),
        (
            "org.example.daybook.drawers.describeDrawer",
            json!({"drawer": doc}),
        ),
        (
            "org.example.daybook.drawers.listMembers",
            json!({"drawer": doc}),
        ),
        (
            "org.example.daybook.drawers.addEntry",
            json!({
                "drawer": doc,
                "command": cmd,
                "item": {"$type": "org.example.daybook.drawer.entries.docItem", "doc": doc},
                "share": {"$type": "org.example.daybook.drawer.entries.noShare", "empty": true},
            }),
        ),
        (
            "org.example.daybook.drawers.shareDoc",
            json!({"command": cmd, "doc": doc, "with": doc, "level": "read", "from": doc}),
        ),
        (
            "org.example.daybook.drawers.unshare",
            json!({"command": cmd, "share": "s1"}),
        ),
        (
            "org.example.daybook.drawers.changeText",
            json!({"capability": cap, "drawer": doc, "title": "Oak"}),
        ),
        (
            "org.example.daybook.drawers.addInventory",
            json!({"capability": cap, "drawer": doc, "name": "main"}),
        ),
        (
            "org.example.daybook.drawers.invites.issueInvite",
            json!({"drawer": doc, "grantRole": "memberEdit", "notice": {"title": "Oak"}}),
        ),
        (
            "org.example.daybook.drawers.invites.listInvites",
            json!({"drawer": doc}),
        ),
        (
            "org.example.daybook.drawers.invites.openInvite",
            json!({"inviteLink": "uAAA"}),
        ),
        (
            "org.example.daybook.drawers.invites.submitInviteBid",
            json!({"inviteLink": "uAAA"}),
        ),
        (
            "org.example.daybook.drawers.profiles.fetchProfile",
            json!({"drawer": doc, "proxy": doc}),
        ),
        (
            "org.example.daybook.drawers.profiles.presentProfile",
            json!({"drawer": doc, "present": {"as": "stated", "displayName": "Robin"}}),
        ),
    ]
}

#[test]
fn a_well_formed_request_passes_and_a_broken_one_does_not() {
    let files: std::collections::BTreeMap<_, _> = every_builtin()
        .into_iter()
        .map(|(nsid, file)| (nsid, file.unwrap()))
        .collect();
    for (nsid, valid) in valid_requests() {
        let file = &files[nsid];
        let validator = super::position_validator(file, &[], request_position(file))
            .unwrap()
            .unwrap();
        assert_eq!(validator.violations(&valid), Vec::<String>::new(), "{nsid}");
        let first = valid.as_object().unwrap().keys().next().unwrap().clone();
        let mut wrong_type = valid.clone();
        wrong_type[&first] = json!(7);
        assert!(
            !validator.violations(&wrong_type).is_empty(),
            "{nsid}: `{first}` as a number"
        );
        let mut missing = valid.clone();
        missing.as_object_mut().unwrap().remove(&first);
        assert!(
            !validator.violations(&missing).is_empty(),
            "{nsid}: without `{first}`"
        );
    }
}

#[test]
fn a_nested_wrong_type_and_an_unknown_variant_are_refused() {
    let file = lexicon_of::<big_cabinet_core::drawer::service::MintHostCapability>();
    let validator = super::position_validator(&file, &[], super::Position::Input)
        .unwrap()
        .unwrap();
    let broken = json!({"scope": {"drawers": {}, "create": "yes"}, "rights": ["use"]});
    assert!(!validator.violations(&broken).is_empty());
}

fn coercion(nsid_params: &Value, query: &[(&str, &str)]) -> Result<Value, Vec<String>> {
    super::coerce_parameters(nsid_params, query)
        .map(Value::Object)
        .map_err(|errors| errors.iter().map(ToString::to_string).collect())
}

fn params() -> Value {
    json!({
        "type": "params",
        "required": ["name"],
        "properties": {
            "name": {"type": "string", "format": "datetime"},
            "limit": {"type": "integer", "minimum": 1, "maximum": 100},
            "flag": {"type": "boolean"},
            "tags": {"type": "array", "items": {"type": "string"}},
            "ns": {"type": "array", "items": {"type": "integer"}},
        }
    })
}

#[test]
fn a_query_string_coerces_to_the_types_the_parameters_declare() {
    assert_eq!(
        coercion(
            &params(),
            &[
                ("name", "x"),
                ("limit", "5"),
                ("flag", "false"),
                ("tags", "a"),
                ("tags", "b"),
                ("ns", "1"),
                ("ns", "-2")
            ]
        ),
        Ok(json!({"name": "x", "limit": 5, "flag": false, "tags": ["a", "b"], "ns": [1, -2]}))
    );
    // One occurrence of an array parameter is still an array.
    assert_eq!(
        coercion(&params(), &[("tags", "a")]),
        Ok(json!({"tags": ["a"]}))
    );
}

/// atproto precedent: a name the Lexicon does not declare is dropped, not refused.
#[test]
fn an_undeclared_parameter_is_ignored() {
    assert_eq!(
        coercion(
            &params(),
            &[("name", "x"), ("cacheBuster", "9f3"), ("limit", "7")]
        ),
        Ok(json!({"name": "x", "limit": 7}))
    );
}

/// A declared parameter the query omits takes the Lexicon's `default`; one it gives wins.
#[test]
fn an_omitted_parameter_takes_its_default() {
    let declared = json!({
        "type": "params",
        "properties": {
            "limit": {"type": "integer", "default": 50},
            "flag": {"type": "boolean", "default": false},
            "tags": {"type": "array", "items": {"type": "string"}, "default": ["a"]},
            "plain": {"type": "string"},
        }
    });
    assert_eq!(
        coercion(&declared, &[]),
        Ok(json!({"limit": 50, "flag": false, "tags": ["a"]}))
    );
    assert_eq!(
        coercion(&declared, &[("limit", "3"), ("tags", "z")]),
        Ok(json!({"limit": 3, "flag": false, "tags": ["z"]}))
    );
}

#[test]
fn each_bad_parameter_is_named_with_its_own_reason() {
    assert_eq!(
        coercion(
            &params(),
            &[
                ("limit", "five"),
                ("flag", "yes"),
                ("name", "a"),
                ("name", "b"),
                ("ns", "1"),
                ("ns", "x")
            ]
        ),
        Err(vec![
            "parameter `flag`: `yes` is not `true` or `false`".to_owned(),
            "parameter `limit`: `five` is not an integer".to_owned(),
            "parameter `name`: is given 2 times but is not an array".to_owned(),
            "parameter `ns`: `x` is not an integer".to_owned(),
        ])
    );
}

/// Coercion types the string; the position validator then holds it to bounds, formats and
/// required names.
#[test]
fn bounds_formats_and_required_names_are_the_validators() {
    let file = json!({
        "lexicon": 1,
        "id": "org.example.test.get",
        "defs": {"main": {"type": "query", "parameters": params(), "output": {"encoding": "application/json", "schema": {"type": "object", "properties": {}}}}}
    });
    let validator = super::position_validator(&file, &[], super::Position::Parameters)
        .unwrap()
        .unwrap();
    let check = |query: &[(&str, &str)]| {
        validator.violations(&Value::Object(
            super::coerce_parameters(&params(), query).unwrap(),
        ))
    };
    assert!(check(&[("name", "2026-01-01T00:00:00Z"), ("limit", "100")]).is_empty());
    assert!(!check(&[("name", "2026-01-01T00:00:00Z"), ("limit", "0")]).is_empty());
    assert!(!check(&[("name", "2026-01-01T00:00:00Z"), ("limit", "101")]).is_empty());
    assert!(!check(&[("name", "not a time")]).is_empty());
    assert!(!check(&[("limit", "5")]).is_empty());
}

/// An `unknown` admits any object and nothing else, and a union admits a variant it does not
/// carry unless it is closed.
#[test]
fn unknown_admits_objects_only_and_an_open_union_admits_other_variants() {
    let file = json!({
        "lexicon": 1,
        "id": "org.example.test.put",
        "defs": {
            "main": {"type": "procedure", "input": {"encoding": "application/json", "schema": {
                "type": "object", "required": ["any", "pick"],
                "properties": {"any": {"type": "unknown"}, "pick": {"type": "union", "refs": ["#a"]}}
            }}},
            "a": {"type": "object", "required": ["n"], "properties": {"n": {"type": "integer"}}}
        }
    });
    let validator = super::position_validator(&file, &[], super::Position::Input)
        .unwrap()
        .unwrap();
    let a = json!({"$type": "org.example.test.put#a", "n": 1});
    assert!(
        validator
            .violations(&json!({"any": {"x": 1}, "pick": a}))
            .is_empty()
    );
    assert!(
        !validator
            .violations(&json!({"any": 3, "pick": a}))
            .is_empty()
    );
    assert!(
        !validator
            .violations(&json!({"any": [], "pick": a}))
            .is_empty()
    );
    assert!(
        validator
            .violations(&json!({"any": {}, "pick": {"$type": "org.example.other#b"}}))
            .is_empty()
    );
    assert!(
        !validator
            .violations(&json!({"any": {}, "pick": {"$type": "org.example.test.put#a", "n": "x"}}))
            .is_empty()
    );
}

/// Tagged variants that type a field as `T` and `Option<T>` agree on `T`: `ObservedDatum`'s
/// `present` and `removed` both carry `docHeads` as a string array, so a page with either passes
/// the `pollDatums` output check rather than meeting an `unknown` that refuses arrays.
#[test]
fn a_poll_page_with_present_and_removed_datums_passes_its_output_check() {
    let file = lexicon_of::<big_cabinet_core::doc::PollDatums>();
    let validator = super::position_validator(&file, &[], super::Position::Output)
        .unwrap()
        .unwrap();
    let heads = json!(["aa", "bb"]);
    let version = json!({"heads": heads, "clock": 1});
    let page = |datum: Value| {
        json!({"events": [{
            "kind": "datum", "revision": 1, "docId": "z11111111111111111111111111111111",
            "datumKey": "org.example.note", "datum": datum,
        }], "through": 1, "caughtUp": true})
    };
    for datum in [
        json!({"state": "present", "docHeads": heads, "version": version}),
        json!({"state": "removed", "docHeads": heads, "version": version}),
        json!({"state": "removed", "docHeads": null, "version": version}),
    ] {
        let page = page(datum);
        assert_eq!(validator.violations(&page), Vec::<String>::new(), "{page}");
    }
    assert!(
        !validator
            .violations(&page(
                json!({"state": "present", "docHeads": [1], "version": version})
            ))
            .is_empty(),
        "docHeads stays a string array, not any value"
    );
}
