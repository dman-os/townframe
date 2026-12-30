use serde_json::json;

use super::*;
use crate::datum::DatumMember;
use crate::dnode::DnodeAddress;

fn group(byte: u8) -> GroupKey {
    GroupKey([byte; 32])
}

fn doc(byte: u8) -> DocId {
    DocId::new([byte; 32])
}

fn timestamp(rfc3339: &str) -> Timestamp {
    rfc3339.parse().unwrap()
}

fn sample_link() -> InviteLink {
    InviteLink::V1(InviteLinkV1 {
        kind: KnownInviteKind::DrawerInvite.link_kind().to_owned(),
        invite_drawer: DrawerRef {
            drawer: DrawerId::new(group(0x11)),
            descriptor: doc(0x22),
        },
        invite_doc: doc(0x33),
        reader_bundle: SecretBytes::new(vec![0xaa, 0xbb, 0xcc, 0xdd]),
        addresses: vec![
            DnodeAddress::iroh("endpointticket12345").unwrap(),
            DnodeAddress::iroh("relayticket67890").unwrap(),
        ],
        node_card: vec![0x01, 0x02, 0x03],
        expires_at_ms: Some(1_765_000_000_000),
    })
}

#[test]
fn b64url_and_commitments_are_deterministic_and_domain_separated() {
    let raw = [0x42u8; 32];
    let encoded = encode_b64url(&raw);
    assert!(!encoded.contains('='), "base64url must be unpadded");
    assert_eq!(decode_b64url(&encoded).unwrap(), raw);
    assert_eq!(decode_b64url_32(&encoded).unwrap(), raw);

    assert_eq!(
        decode_b64url("not valid base64!"),
        Err(InviteCodecError::InvalidBase64Url)
    );
    assert_eq!(
        decode_b64url_32(&encode_b64url(&[1, 2, 3])),
        Err(InviteCodecError::InvalidLength32 { actual: 3 })
    );

    let nonce = [0x99u8; 32];
    let key = group(0x55);
    let drawer_commit = drawer_invite_commitment(DrawerId::new(key), &nonce);
    let pairing_commit = pairing_invite_commitment(key, &nonce);
    assert_ne!(
        drawer_commit, pairing_commit,
        "drawer-invite and pairing-invite commitments must be domain-separated"
    );
    assert_ne!(
        drawer_commit,
        drawer_invite_commitment(DrawerId::new(group(0x56)), &nonce)
    );
    assert_ne!(
        drawer_commit,
        drawer_invite_commitment(DrawerId::new(key), &[0x98u8; 32])
    );

    let expected_drawer = *blake3::Hasher::new()
        .update(b"drawer-invite")
        .update(&key.0)
        .update(&nonce)
        .finalize()
        .as_bytes();
    assert_eq!(drawer_commit, expected_drawer);
}

#[test]
fn secret_bytes_redacts_debug_and_round_trips() {
    let secret = SecretBytes::from(vec![0xde, 0xad, 0xbe, 0xef]);
    assert_eq!(format!("{secret:?}"), "SecretBytes(..)");
    assert_eq!(secret.len(), 4);
    assert!(!secret.is_empty());
    assert_eq!(secret.as_slice(), &[0xde, 0xad, 0xbe, 0xef]);
    assert_eq!(secret.as_ref(), &[0xde, 0xad, 0xbe, 0xef]);
    assert!(SecretBytes::default().is_empty());
}

#[test]
fn invite_link_round_trips_binary_bare_and_fragment_urls_and_rejects_bad_envelopes() {
    let link = sample_link();
    let bytes = link.to_bytes();
    assert_eq!(bytes.as_slice()[0], 1, "version byte 1 prefixes V1");
    assert_eq!(InviteLink::from_bytes(bytes.as_slice()).unwrap(), link);

    let bare = link.encode_bare();
    assert!(bare.starts_with('u'));
    assert_eq!(link.to_string(), bare);
    assert_eq!(InviteLink::parse(&bare).unwrap(), link);
    assert_eq!(bare.parse::<InviteLink>().unwrap(), link);
    assert_eq!(InviteLink::parse(&format!("  #{bare} \n")).unwrap(), link);

    let url = link.encode_url("https://app.daybook.example/invite");
    assert_eq!(url, format!("https://app.daybook.example/invite#{bare}"));
    assert_eq!(InviteLink::parse(&url).unwrap(), link);

    let replaced = link.encode_url("https://app.daybook.example/invite#stale-fragment");
    assert_eq!(replaced, url);

    assert_eq!(InviteLink::from_bytes(&[]), Err(InviteLinkError::Empty));
    assert_eq!(
        InviteLink::from_bytes(&[2, 0x00]),
        Err(InviteLinkError::UnsupportedVersion(2))
    );
    assert_eq!(
        InviteLink::from_bytes(&[1, 0xff, 0xff]),
        Err(InviteLinkError::MalformedEnvelope)
    );

    let mut trailing = bytes.as_slice().to_vec();
    trailing.push(0x00);
    assert_eq!(
        InviteLink::from_bytes(&trailing),
        Err(InviteLinkError::MalformedEnvelope)
    );

    assert_eq!(InviteLink::parse("   "), Err(InviteLinkError::Empty));
    assert_eq!(
        InviteLink::parse("https://app.example/invite#"),
        Err(InviteLinkError::Empty)
    );
    assert_eq!(
        InviteLink::parse("zBase58InsteadOfBase64Url"),
        Err(InviteLinkError::InvalidMultibase)
    );
    assert_eq!(
        InviteLink::parse("u***not_b64***"),
        Err(InviteLinkError::InvalidBase64Url)
    );

    // Malformed / empty fields or unknown dnode transports inside postcard V1 are rejected.
    let bad_addr_wire = postcard::to_allocvec(&(
        "drawer-invite",
        ([1u8; 32], [2u8; 32]),
        [3u8; 32],
        vec![9u8],
        vec!["dnode:gopher:example.com"],
        vec![8u8],
        None::<u64>,
    ))
    .unwrap();
    let mut bad_addr_env = vec![1u8];
    bad_addr_env.extend_from_slice(&bad_addr_wire);
    assert!(matches!(
        InviteLink::from_bytes(&bad_addr_env),
        Err(InviteLinkError::InvalidAddress(_))
    ));

    for (kind, reader, addrs, card) in [
        ("", vec![1u8], vec!["dnode:iroh:ticket"], vec![1u8]),
        (
            "drawer-invite",
            vec![],
            vec!["dnode:iroh:ticket"],
            vec![1u8],
        ),
        ("drawer-invite", vec![1u8], vec![], vec![1u8]),
        (
            "drawer-invite",
            vec![1u8],
            vec!["dnode:iroh:ticket"],
            vec![],
        ),
    ] {
        let wire = postcard::to_allocvec(&(
            kind,
            ([1u8; 32], [2u8; 32]),
            [3u8; 32],
            reader,
            addrs,
            card,
            None::<u64>,
        ))
        .unwrap();
        let mut env = vec![1u8];
        env.extend_from_slice(&wire);
        assert_eq!(
            InviteLink::from_bytes(&env),
            Err(InviteLinkError::MalformedEnvelope)
        );
    }
}

#[test]
fn open_vocabularies_report_known_mirrors_and_preserve_unknown_strings() {
    for known in KnownInviteKind::ALL {
        let open = InviteKind::from(known);
        assert_eq!(open.known(), Some(known));
        assert_eq!(open.as_str(), known.as_str());
        assert_eq!(
            KnownInviteKind::from_link_kind(known.link_kind()),
            Some(known)
        );
    }
    assert_eq!(KnownInviteKind::from_link_kind("future-invite"), None);
    let unknown_kind: InviteKind = serde_json::from_value(json!("workspaceInvite")).unwrap();
    assert_eq!(unknown_kind, InviteKind::Unknown("workspaceInvite".into()));
    assert_eq!(unknown_kind.known(), None);
    assert_eq!(
        serde_json::to_value(&unknown_kind).unwrap(),
        json!("workspaceInvite")
    );

    for known in KnownInviteGrantRole::ALL {
        let open = InviteGrantRole::from(known);
        assert_eq!(open.known(), Some(known));
        assert_eq!(open.as_str(), known.as_str());
    }
    let unknown_role: InviteGrantRole = serde_json::from_value(json!("auditor")).unwrap();
    assert_eq!(unknown_role.known(), None);
    assert_eq!(
        serde_json::to_value(&unknown_role).unwrap(),
        json!("auditor")
    );

    assert_eq!(
        InviteDocStatus::from(KnownInviteDocStatus::Open).known(),
        Some(KnownInviteDocStatus::Open)
    );
    assert_eq!(InviteDocStatus::Unknown("paused".into()).known(), None);

    assert_eq!(
        InviteRecordStatus::from(KnownInviteRecordStatus::Expired).known(),
        Some(KnownInviteRecordStatus::Expired)
    );
    assert_eq!(InviteRecordStatus::Unknown("archived".into()).known(), None);

    assert_eq!(
        InviteAdmissionStatus::from(KnownInviteAdmissionStatus::Admitted).known(),
        Some(KnownInviteAdmissionStatus::Admitted)
    );
    assert_eq!(
        InviteAdmissionStatus::Unknown("deferred".into()).known(),
        None
    );
}

#[test]
fn all_invite_datums_have_expected_ids_and_round_trip_unknown_fields_and_vocabularies() {
    assert_eq!(Invite::ID, "org.example.daybook.invite");
    assert_eq!(InviteBid::ID, "org.example.daybook.invite.bid");
    assert_eq!(InviteRecord::ID, "org.example.daybook.invite.record");
    assert_eq!(InviteAdmission::ID, "org.example.daybook.invite.admission");

    let invite_json = json!({
        "kind": "futureHandshake",
        "status": "throttled",
        "notice": {
            "tier": "customBanner",
            "title": "Team Wiki",
            "futureNoticeField": {"theme": "warm"}
        },
        "usher": "dtxt:datum:self/org.example.daybook.nodeTicket/usher",
        "inboxGroup": group(7).to_string(),
        "bidAt": ["dtxt:datum:self/org.example.daybook.anchorOffer/bids"],
        "collectAt": ["dtxt:datum:self/org.example.daybook.nodeTicket/collect"],
        "expiresAt": "2026-12-06T12:00:00Z",
        "nonce": encode_b64url(&[0x11; 32]),
        "targetCommitment": encode_b64url(&[0x22; 32]),
        "futureTopField": [1, 2, 3]
    });
    let invite: Invite = serde_json::from_value(invite_json.clone()).unwrap();
    assert_eq!(invite.kind.known(), None);
    assert_eq!(invite.status.known(), None);
    assert_eq!(
        invite.notice.tier,
        InviteNoticeTier::Unknown("customBanner".into())
    );
    let preview = crate::drawer::service::InviteNotice::from(invite.notice.clone());
    assert_eq!(
        serde_json::to_value(preview).unwrap(),
        json!({
            "title": "Team Wiki", "futureNoticeField": {"theme": "warm"}
        })
    );
    assert_eq!(serde_json::to_value(&invite).unwrap(), invite_json);

    let bid_json = json!({
        "kind": "futureHandshake",
        "offeredGroup": group(8).to_string(),
        "proof": [encode_b64url(b"op-1"), encode_b64url(b"op-2")],
        "node": "dtxt:datum:self/org.example.daybook.nodeTicket/main",
        "profile": "dtxt:datum:self/org.example.daybook.profile/main",
        "identity": null,
        "expiresAt": "2026-12-06T12:00:00Z",
        "futureBidField": {"attestation": true}
    });
    let bid: InviteBid = serde_json::from_value(bid_json.clone()).unwrap();
    assert_eq!(bid.kind.known(), None);
    assert_eq!(serde_json::to_value(&bid).unwrap(), bid_json);

    let record_json = json!({
        "inviteDrawer": group(1).to_string(),
        "inviteDescriptor": doc(2).to_string(),
        "inviteDoc": doc(3).to_string(),
        "kind": "drawerInvite",
        "grantRole": "futureRole",
        "status": "futureStatus",
        "createdBy": group(4).to_string(),
        "createdAt": "2026-12-05T09:00:00Z",
        "maxAdmissions": 5,
        "nonce": encode_b64url(&[0x33; 32]),
        "targetCommitment": encode_b64url(&[0x44; 32]),
        "usherBundle": encode_b64url(b"usher-bundle"),
        "ownerGroup": group(5).to_string(),
        "ownerStewardBundle": encode_b64url(b"steward-bundle"),
        "ownerDeviceBundle": encode_b64url(b"device-bundle"),
        "readerId": group(6).to_string(),
        "futureRecordField": "kept"
    });
    let record: InviteRecord = serde_json::from_value(record_json.clone()).unwrap();
    assert_eq!(record.kind.known(), Some(KnownInviteKind::DrawerInvite));
    assert_eq!(record.grant_role.known(), None);
    assert_eq!(record.status.known(), None);
    assert_eq!(
        record.invite_drawer_ref(),
        DrawerRef {
            drawer: DrawerId::new(group(1)),
            descriptor: doc(2),
        }
    );
    assert_eq!(serde_json::to_value(&record).unwrap(), record_json);

    let admission_json = json!({
        "inviteDrawer": group(1).to_string(),
        "inviteRealm": group(9).to_string(),
        "inviteRealmDescriptor": doc(10).to_string(),
        "bidDoc": doc(11).to_string(),
        "offeredGroup": group(12).to_string(),
        "deviceCard": encode_b64url(b"d-card"),
        "proof": [encode_b64url(b"proof-1")],
        "status": "quarantined",
        "decidedBy": group(4).to_string(),
        "decidedAt": "2026-12-05T10:30:00Z",
        "futureAdmissionField": 99
    });
    let admission: InviteAdmission = serde_json::from_value(admission_json.clone()).unwrap();
    assert_eq!(admission.status.known(), None);
    assert_eq!(
        admission.invite_realm_ref(),
        DrawerRef {
            drawer: DrawerId::new(group(9)),
            descriptor: doc(10),
        }
    );
    assert_eq!(serde_json::to_value(&admission).unwrap(), admission_json);
}

#[test]
fn notice_fields_are_independent_and_only_storage_has_a_tier() {
    use crate::drawer::service;

    for (wire, tier) in [
        (json!({}), "minimal"),
        (json!({"title": "Oak"}), "titled"),
        (json!({"summary": "Join us"}), "detailed"),
        (
            json!({"title": "Oak", "summary": "Join us", "future": {"icon": 3}}),
            "detailed",
        ),
    ] {
        let notice: service::InviteNotice = serde_json::from_value(wire.clone()).unwrap();
        let stored = InviteNotice::from(notice);
        let mut expected = wire.clone();
        expected["tier"] = json!(tier);
        assert_eq!(serde_json::to_value(&stored).unwrap(), expected);
        assert_eq!(
            serde_json::to_value(service::InviteNotice::from(stored)).unwrap(),
            wire
        );
    }
    // An extension cannot override the field reserved by the stored record.
    let input: service::InviteNotice = serde_json::from_value(json!({"tier": "detailed"})).unwrap();
    assert_eq!(
        serde_json::to_value(InviteNotice::from(input)).unwrap(),
        json!({"tier": "minimal"})
    );
}

#[test]
fn issue_invite_carries_only_an_explicitly_selected_host() {
    use crate::drawer::service::IssueInvite;

    let mut wire = json!({
        "drawer": DrawerId::new(group(1)),
        "grantRole": "memberRead",
        "notice": {}
    });
    let direct: IssueInvite = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(direct).unwrap(), wire);
    wire["host"] = json!({"contactCard": "admin", "addresses": ["dnode:iroh:host"]});
    let hosted: IssueInvite = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(hosted).unwrap(), wire);
}

#[test]
fn identity_is_shared_for_bid_review_but_not_in_the_decision_view() {
    use crate::drawer::service::InviteAdmissionView;
    use crate::drawer::service::InviteBidView;
    use crate::drawer::service::SubmitInviteBid;

    let identity = json!({
        "method": {"$type": "org.example.daybook.identity.did", "did": "did:plc:alice", "proof": "sig"},
        "alsoKnownAs": []
    });
    let submit = json!({"inviteLink": "link", "displayName": "Alice", "identity": identity});
    let request: SubmitInviteBid = serde_json::from_value(submit.clone()).unwrap();
    assert_eq!(serde_json::to_value(request).unwrap(), submit);

    let mut review = json!({
        "inviteRealm": DrawerId::new(group(1)),
        "bidDoc": doc(3), "offeredGroup": group(4), "displayName": "Alice",
        "verification": "claimed", "identity": identity
    });
    let pending: InviteBidView = serde_json::from_value(review.clone()).unwrap();
    assert_eq!(serde_json::to_value(pending).unwrap(), review);

    review["status"] = json!("rejected");
    review["didClaim"] = json!("did:plc:alice");
    let decision: InviteAdmissionView = serde_json::from_value(review).unwrap();
    let public = serde_json::to_value(decision).unwrap();
    assert_eq!(public["displayName"], "Alice");
    assert!(public.get("identity").is_none());
    assert!(public.get("didClaim").is_none());
}

#[cfg(feature = "schemars")]
mod declaration {
    use std::collections::BTreeMap;

    use automerge::Automerge;
    use automerge::ROOT;

    use super::*;
    use crate::anchoring;
    use crate::datum::Bundle;
    use crate::datum::CompiledSchema;
    use crate::datum::Declaration;
    use crate::datum::Universe;
    use crate::datum::hydrate_value;
    use crate::datum::reconcile_json_atomic;
    use crate::dmeta::BranchPath;
    use crate::dmeta::Dmeta;
    use crate::dpath::DpathClaim;
    use crate::drawer::Drawer;
    use crate::drawer::DrawerChildEntry;
    use crate::drawer::DrawerDocEntry;
    use crate::drawer::DrawerMetaDoc;
    use crate::drawer::DrawerRoster;
    use crate::drawer::DrawerSuccessor;
    use crate::drawer::KnownDrawerEntry;
    use crate::drawer::SelfDocLayout;
    use crate::drawer::SingleGroupLayout;
    use crate::drawer::node::DrawerDescriptor;
    use crate::profile::DidKeyAttestation;
    use crate::profile::Profile;
    use crate::reference::node_type_libraries;
    use crate::text::TextDatum;

    fn full_core_universe() -> Universe {
        let core = [
            Declaration::of::<Dmeta>().expect("dmeta declaration"),
            Declaration::of::<BranchPath>().expect("branch declaration"),
            Declaration::of::<DpathClaim>().expect("dpath declaration"),
            Declaration::of::<Drawer>().expect("drawer declaration"),
            Declaration::of::<SelfDocLayout>().expect("self-doc layout declaration"),
            Declaration::of::<SingleGroupLayout>().expect("single-group layout declaration"),
            Declaration::of::<DrawerRoster>().expect("drawer roster declaration"),
            Declaration::of::<DrawerDocEntry>().expect("drawer doc entry declaration"),
            Declaration::of::<DrawerChildEntry>().expect("drawer child entry declaration"),
            Declaration::of::<DrawerMetaDoc>().expect("drawer meta doc declaration"),
            Declaration::of::<KnownDrawerEntry>().expect("known drawer entry declaration"),
            Declaration::of::<DrawerDescriptor>().expect("drawer descriptor declaration"),
            Declaration::of::<DrawerSuccessor>().expect("drawer successor declaration"),
            Declaration::of::<Invite>().expect("invite declaration"),
            Declaration::of::<InviteBid>().expect("invite bid declaration"),
            Declaration::of::<InviteRecord>().expect("invite record declaration"),
            Declaration::of::<InviteAdmission>().expect("invite admission declaration"),
            Declaration::of::<Profile>().expect("profile declaration"),
            Declaration::of::<TextDatum>().expect("text declaration"),
            Declaration::of::<DidKeyAttestation>().expect("did:key attestation declaration"),
        ];
        Universe::collect(core.into_iter().chain(anchoring::tests::declarations()))
    }

    fn admit_all(universe: &Universe) -> BTreeMap<String, CompiledSchema> {
        let bundle = Bundle::new(universe, Vec::new());
        bundle
            .validate()
            .expect("core + invite universe forms a valid bundle");
        let lexicons = bundle
            .lexicons()
            .expect("core + invite datums publish lexicons");
        assert_eq!(lexicons.len(), universe.datums.len());

        let mut compiled = BTreeMap::new();
        for (index, lexicon) in lexicons.iter().enumerate() {
            let datum = &universe.datums[index];
            assert_eq!(datum.id, lexicon.id);
            let carried: Vec<&serde_json::Value> = lexicons
                .iter()
                .enumerate()
                .filter(|(other, _)| *other != index)
                .map(|(_, other)| &other.file)
                .chain(node_type_libraries())
                .collect();
            let schema = bundle
                .validate_lexicon(&datum.id, &lexicon.file, &carried)
                .unwrap_or_else(|error| panic!("admission failed for {}: {error}", datum.id));
            compiled.insert(datum.id.clone(), schema);
        }
        compiled
    }

    fn round_trip_through_automerge<T>(compiled: &CompiledSchema, value: &T, paths: &[&str]) -> T
    where
        T: DatumMember + Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
    {
        let mut wire = serde_json::to_value(value).unwrap();
        wire["$type"] = json!(T::ID);
        let mut doc = Automerge::new();
        reconcile_json_atomic(
            doc.transaction(),
            compiled,
            &ROOT,
            "main".into(),
            wire.clone(),
        )
        .unwrap()
        .commit();
        let hydrated = hydrate_value(&doc, &ROOT, "main".into(), compiled).unwrap();
        assert_eq!(
            hydrated, wire,
            "Automerge codec must preserve JSON wire losslessly"
        );
        let mut found: Vec<_> = crate::datum::declared_references(compiled, &hydrated)
            .into_iter()
            .map(|edge| edge.path)
            .collect();
        found.sort_unstable();
        assert_eq!(found, paths, "{} reference positions", T::ID);
        let mut map = hydrated.as_object().unwrap().clone();
        map.remove("$type");
        let decoded: T = serde_json::from_value(map.into()).unwrap();
        assert_eq!(&decoded, value);
        decoded
    }

    #[test]
    fn lexicon_chain_declares_publishes_admits_and_round_trips_through_automerge() {
        // Steps 1, 2, 3: Declaration::of, Universe::collect with all core datums, and
        // Bundle::validate_lexicon with node_type_libraries() carried.
        let universe = full_core_universe();
        let compiled = admit_all(&universe);

        // Step 4: Automerge + JSON codec round-trip for known values, unknown extra fields
        // (both top-level and nested InviteNotice), and unknown open-string variants.
        let known_invite = Invite {
            kind: KnownInviteKind::DrawerInvite.into(),
            status: KnownInviteDocStatus::Open.into(),
            notice: InviteNotice {
                tier: InviteNoticeTier::Detailed,
                title: Some("Design Notes".into()),
                summary: Some("Shared research drawer".into()),
                extra: Default::default(),
            },
            usher: DatumReference::parse("dtxt:datum:self/org.example.daybook.nodeTicket/usher")
                .unwrap(),
            inbox_group: Some(group(1)),
            bid_at: vec![
                DatumReference::parse("dtxt:datum:self/org.example.daybook.anchorOffer/bids")
                    .unwrap(),
            ],
            collect_at: vec![
                DatumReference::parse("dtxt:datum:self/org.example.daybook.nodeTicket/collect")
                    .unwrap(),
            ],
            expires_at: Some(timestamp("2026-12-06T00:00:00Z")),
            nonce: encode_b64url(&[0xaa; 32]),
            target_commitment: encode_b64url(&[0xbb; 32]),
            extra: Default::default(),
        };
        let rt_known = round_trip_through_automerge(
            &compiled[Invite::ID],
            &known_invite,
            &["/bidAt/0", "/collectAt/0", "/usher"],
        );
        assert_eq!(rt_known.kind.known(), Some(KnownInviteKind::DrawerInvite));
        assert_eq!(rt_known.status.known(), Some(KnownInviteDocStatus::Open));
        assert_eq!(rt_known.notice.tier, InviteNoticeTier::Detailed);

        let foreign_invite = Invite {
            kind: InviteKind::Unknown("orgInvite".into()),
            status: InviteDocStatus::Unknown("frozen".into()),
            notice: InviteNotice {
                tier: InviteNoticeTier::Unknown("avatarCard".into()),
                title: None,
                summary: None,
                extra: [("iconCid".into(), json!("bafk..."))].into(),
            },
            usher: known_invite.usher.clone(),
            inbox_group: None,
            bid_at: vec![],
            collect_at: vec![],
            expires_at: None,
            nonce: encode_b64url(&[0xcc; 32]),
            target_commitment: encode_b64url(&[0xdd; 32]),
            extra: [("futurePolicy".into(), json!({"sponsored": true}))].into(),
        };
        let rt_foreign =
            round_trip_through_automerge(&compiled[Invite::ID], &foreign_invite, &["/usher"]);
        assert_eq!(rt_foreign.kind.known(), None);
        assert_eq!(rt_foreign.status.known(), None);
        assert_eq!(
            rt_foreign.notice.tier,
            InviteNoticeTier::Unknown("avatarCard".into())
        );

        let foreign_bid = InviteBid {
            kind: InviteKind::Unknown("pairingV2".into()),
            offered_group: group(2),
            proof: vec![encode_b64url(b"p1")],
            node: DatumReference::parse("dtxt:datum:self/org.example.daybook.nodeTicket/main")
                .unwrap(),
            profile: Some(
                DatumReference::parse("dtxt:datum:self/org.example.daybook.profile/main").unwrap(),
            ),
            identity: Some(
                DatumReference::parse("dtxt:datum:self/org.example.daybook.identity/main").unwrap(),
            ),
            expires_at: known_invite.expires_at,
            extra: [("hardwareKey".into(), json!(true))].into(),
        };
        let rt_bid = round_trip_through_automerge(
            &compiled[InviteBid::ID],
            &foreign_bid,
            &["/identity", "/node", "/profile"],
        );
        assert_eq!(rt_bid.kind.known(), None);

        let anonymous_bid = InviteBid {
            kind: InviteKind::DrawerInvite,
            profile: None,
            identity: None,
            expires_at: None,
            ..foreign_bid
        };
        round_trip_through_automerge(&compiled[InviteBid::ID], &anonymous_bid, &["/node"]);

        let foreign_record = InviteRecord {
            invite_drawer: group(3),
            invite_descriptor: doc(4),
            invite_doc: doc(5),
            kind: KnownInviteKind::PairingInvite.into(),
            grant_role: InviteGrantRole::Unknown("observer".into()),
            status: InviteRecordStatus::Unknown("revoking".into()),
            created_by: group(6),
            created_at: timestamp("2026-12-05T08:15:30Z"),
            expires_at: Some(timestamp("2026-12-12T08:15:30Z")),
            nonce: encode_b64url(&[0x12; 32]),
            target_commitment: encode_b64url(&[0x34; 32]),
            usher_bundle: encode_b64url(b"u-bundle"),
            owner_group: group(7),
            owner_steward_bundle: encode_b64url(b"s-bundle"),
            owner_device_bundle: encode_b64url(b"d-bundle"),
            reader_id: group(8),
            bootstrap: Some(crate::invite::InviteBootstrap {
                via: DatumReference::parse(&format!(
                    "dtxt:datum:{}/org.example.daybook.nodeTicket/main",
                    doc(9)
                ))
                .unwrap(),
                contact_card: encode_b64url(b"invite-device"),
                extra: [("future".into(), json!(true))].into(),
            }),
            extra: [("note".into(), json!("conference qr"))].into(),
        };
        let rt_record = round_trip_through_automerge(
            &compiled[InviteRecord::ID],
            &foreign_record,
            &["/bootstrap/via"],
        );
        assert_eq!(rt_record.kind.known(), Some(KnownInviteKind::PairingInvite));
        assert_eq!(rt_record.grant_role.known(), None);
        assert_eq!(rt_record.status.known(), None);

        let foreign_admission = InviteAdmission {
            invite_drawer: group(3),
            invite_realm: group(9),
            invite_realm_descriptor: doc(10),
            bid_doc: doc(11),
            offered_group: group(12),
            profile_doc: None,
            device_card: encode_b64url(b"invitee-device"),
            proof: vec![],
            display_name: Some("Alice".into()),
            status: InviteAdmissionStatus::Unknown("heldForReview".into()),
            decided_by: Some(group(6)),
            decided_at: Some(timestamp("2026-12-05T09:00:00Z")),
            extra: [("auditReason".into(), json!("manual check"))].into(),
        };
        let rt_admission =
            round_trip_through_automerge(&compiled[InviteAdmission::ID], &foreign_admission, &[]);
        assert_eq!(rt_admission.status.known(), None);

        let profile = Profile {
            display_name: Some("Alice".into()),
            attestation: None,
            extra: [("futureField".into(), json!({"badge": "host"}))].into(),
        };
        let rt_profile = round_trip_through_automerge(&compiled[Profile::ID], &profile, &[]);
        assert_eq!(rt_profile, profile);
    }
}
