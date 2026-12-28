use serde_json::json;

use super::*;
use crate::DocId;
use crate::drawer::GroupKey;

fn drawer() -> DrawerRef {
    DrawerRef {
        drawer: GroupKey([1; 32]).into(),
        descriptor: DocId::new([2; 32]),
    }
}

#[test]
fn request_carries_terms_without_an_allowance() {
    let mut wire = json!({
        "request": ([3u8; 16]),
        "reference": drawer(),
        "introducer": ([4u8; 32]),
        "expiresAtMs": 123,
        "limits": {"bytes": 4194304, "objects": 1000, "concurrent": 4}
    });
    let request: RequestAnchoring = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(request).unwrap(), wire);
    let mut with_unknown_limit = wire.clone();
    with_unknown_limit["limits"]["future"] = json!(1);
    assert!(serde_json::from_value::<RequestAnchoring>(with_unknown_limit).is_err());
    wire["allowance"] = json!(([0u8; 16]));
    assert!(serde_json::from_value::<RequestAnchoring>(wire).is_err());
}

#[cfg(feature = "schemars")]
pub(crate) fn declarations() -> [crate::datum::Declaration; 8] {
    use crate::datum::Declaration;
    [
        Declaration::of::<DrawerAnchor>().unwrap(),
        Declaration::of::<NodeAddress>().unwrap(),
        Declaration::of::<Contact>().unwrap(),
        Declaration::of::<Identity>().unwrap(),
        Declaration::of::<Did>().unwrap(),
        Declaration::of::<DrawerMember>().unwrap(),
        Declaration::of::<AnchorOffer>().unwrap(),
        Declaration::of::<Anchorship>().unwrap(),
    ]
}

#[cfg(feature = "schemars")]
fn check_storage(id: &str, mut value: serde_json::Value, paths: &[&str]) {
    use std::collections::BTreeMap;
    use std::sync::LazyLock;

    use automerge::Automerge;
    use automerge::ROOT;

    use crate::datum::Bundle;
    use crate::datum::declared_references;
    use crate::datum::hydrate_value;
    use crate::datum::reconcile_json_atomic;

    static SCHEMAS: LazyLock<BTreeMap<String, crate::datum::CompiledSchema>> =
        LazyLock::new(|| {
            let bundle = Bundle::new(&crate::UNIVERSE, Vec::new());
            let lexicons = bundle.lexicons().unwrap();
            lexicons
                .iter()
                .map(|lexicon| {
                    let carried: Vec<_> = lexicons
                        .iter()
                        .filter(|other| other.id != lexicon.id)
                        .map(|other| &other.file)
                        .chain(crate::reference::node_type_libraries())
                        .collect();
                    let schema = bundle
                        .validate_lexicon(&lexicon.id, &lexicon.file, &carried)
                        .unwrap();
                    (lexicon.id.clone(), schema)
                })
                .collect()
        });
    let schema = &SCHEMAS[id];
    value["$type"] = json!(id);
    let mut doc = Automerge::new();
    reconcile_json_atomic(
        doc.transaction(),
        schema,
        &ROOT,
        "main".into(),
        value.clone(),
    )
    .unwrap()
    .commit();
    let hydrated = hydrate_value(&doc, &ROOT, "main".into(), schema).unwrap();
    assert_eq!(hydrated, value);
    let mut found: Vec<_> = declared_references(schema, &hydrated)
        .into_iter()
        .map(|edge| edge.path)
        .collect();
    found.sort();
    assert_eq!(found, paths, "{id}");
}

/// Decode and re-encode `wire` with an unknown field, then store it through the schema this crate
/// publishes for `T`, admitted with every other one carried, and check that nothing was lost and that
/// the references indexed are those at `paths`.
pub(crate) fn carry<T>(mut wire: serde_json::Value, paths: &[&str]) -> T
where
    T: crate::datum::DatumMember + Serialize + serde::de::DeserializeOwned,
{
    wire["future"] = json!({"v": 1});
    let value: T = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&value).unwrap(), wire);
    #[cfg(feature = "schemars")]
    check_storage(T::ID, wire, paths);
    #[cfg(not(feature = "schemars"))]
    let _ = paths;
    value
}

const NODE: &str = "dtxt:datum:self/org.example.daybook.nodeAddress/server-1";
const CONTACT: &str = "dtxt:datum:self/org.example.daybook.contact/main";
const IDENTITY: &str = "dtxt:datum:self/org.example.daybook.identity/main";

#[test]
fn announcements_and_contacts_index_their_explicit_links_only() {
    carry::<NodeAddress>(
        json!({"contactCard": "key", "addresses": ["dnode:iroh:abc"]}),
        &[],
    );
    carry::<DrawerAnchor>(
        json!({
            "drawer": GroupKey([1; 32]), "member": GroupKey([2; 32]),
            "nodes": [NODE], "expiresAt": "2027-01-21T00:00:00Z"
        }),
        &["/nodes/0"],
    );
    carry::<Contact>(
        json!({"petname": "Sam", "identities": [IDENTITY], "nodes": [NODE]}),
        &["/identities/0", "/nodes/0"],
    );
}

#[test]
fn private_records_carry_foreign_terms_and_optional_contacts() {
    let limits = json!({"bytes": 4194304, "objects": 1000, "concurrent": 4});
    let mut offer =
        json!({"contact": null, "nodes": [NODE], "accepts": "anyone", "limits": limits});
    assert_eq!(
        carry::<AnchorOffer>(offer.clone(), &["/nodes/0"]).accepts,
        Accepts::Anyone
    );
    // The storage codec carries a peer's new limits even if this node cannot accept
    // them as enrollment terms.
    #[cfg(feature = "schemars")]
    {
        use crate::datum::DatumMember;
        let mut future = offer.clone();
        future["limits"]["bandwidth"] = json!(123);
        check_storage(AnchorOffer::ID, future, &["/nodes/0"]);
    }
    offer["contact"] = json!(CONTACT);
    offer["accepts"] = json!("byInvite");
    assert_eq!(
        carry::<AnchorOffer>(offer, &["/contact", "/nodes/0"]).accepts,
        Accepts::Unknown("byInvite".into())
    );
    let mut record = json!({
        "side": "requester", "contact": CONTACT, "nodes": [NODE], "counterparty": GroupKey([4; 32]),
        "drawer": drawer(), "member": GroupKey([2; 32]), "status": "active", "limits": limits,
        "requestedAt": "2026-12-22T00:00:00Z", "expiresAt": "2027-01-21T00:00:00Z",
        "introducer": GroupKey([5; 32]), "deviceCard": "key"
    });
    let known = carry::<Anchorship>(record.clone(), &["/contact", "/nodes/0"]);
    assert_eq!(
        (known.side, known.status),
        (Side::Requester, Status::Active)
    );
    record["side"] = json!("host");
    record["status"] = json!("requested");
    record["contact"] = json!(null);
    record["nodes"] = json!([]);
    let host = carry::<Anchorship>(record.clone(), &[]);
    assert_eq!((host.side, host.status), (Side::Host, Status::Requested));
    record["status"] = json!("ended");
    record["member"] = json!(null);
    record["deviceCard"] = json!(null);
    assert_eq!(
        carry::<Anchorship>(record.clone(), &[]).status,
        Status::Ended
    );
    record["side"] = json!("sponsor");
    record["status"] = json!("paused");
    let foreign = carry::<Anchorship>(record, &[]);
    assert_eq!(foreign.side, Side::Unknown("sponsor".into()));
    assert_eq!(foreign.status, Status::Unknown("paused".into()));
}

#[test]
fn identity_methods_and_member_roles_are_open() {
    let unsigned = carry::<Did>(json!({"did": "did:plc:alice"}), &[]);
    assert_eq!(unsigned.proof, None);
    let mut identity = json!({
        "method": {"$type": "org.example.daybook.identity.did", "did": "did:plc:alice", "proof": "sig", "future": true},
        "alsoKnownAs": ["at://alice.example"]
    });
    assert!(matches!(
        carry::<Identity>(identity.clone(), &[]).method,
        IdentityMethod::Did(_)
    ));
    identity["method"] = json!({"$type": "org.example.identity.future", "data": [1, 2]});
    assert!(matches!(
        carry::<Identity>(identity, &[]).method,
        IdentityMethod::Unknown(_)
    ));
    let mut entry = json!({
        "role": "memberEdit", "identity": IDENTITY,
        "profile": "dtxt:datum:self/org.example.daybook.profile/main", "removedAt": null
    });
    assert_eq!(
        carry::<DrawerMember>(entry.clone(), &["/identity", "/profile"]).role,
        MemberRole::MemberEdit
    );
    entry["role"] = json!("publisher");
    entry["identity"] = json!(null);
    entry["removedAt"] = json!("2026-12-22T00:00:00Z");
    assert_eq!(
        carry::<DrawerMember>(entry, &["/profile"]).role,
        MemberRole::Unknown("publisher".into())
    );
}
