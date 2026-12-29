use ed25519_dalek::Signer;
use ed25519_dalek::SigningKey;
use serde_json::json;

use super::*;
use crate::anchoring::Did;
use crate::anchoring::tests::carry;

/// The `did:key` specification's Ed25519 vector for the all-zero seed.
const ZERO_SEED_DID: &str = "did:key:z6MkiTBz1ymuepAQ4HEHYSF1H8quG5GLVVQR3djdX3mDooWp";

struct Person(SigningKey);

impl Person {
    fn new(seed: u8) -> Self {
        Self(SigningKey::from_bytes(&[seed; 32]))
    }

    fn did(&self) -> DidKey {
        DidKey::new(self.0.verifying_key().to_bytes()).unwrap()
    }

    fn sign(&self, message: &[u8]) -> String {
        encode_b64url(&self.0.sign(message).to_bytes())
    }

    fn profile(&self, doc: &DocId) -> Profile {
        Profile {
            display_name: None,
            attestation: Some(ProfileAttestation::DidKey(DidKeyAttestation {
                did: self.did().to_string(),
                subject: attestation_subject(doc),
                signature: self.sign(&attestation_message(&self.did(), doc)),
                extra: Default::default(),
            })),
            extra: Default::default(),
        }
    }

    fn identity(&self, scope: IdentityScope) -> Identity {
        claim(
            self.did().to_string(),
            Some(self.sign(&scope.message(&self.did()))),
        )
    }
}

fn claim(did: String, proof: Option<String>) -> Identity {
    Identity {
        method: IdentityMethod::Did(Did {
            did,
            proof,
            extra: Default::default(),
        }),
        also_known_as: vec![],
        extra: Default::default(),
    }
}

fn bid(offered_group: u8) -> IdentityScope {
    IdentityScope::Bid {
        target_commitment: [7; 32],
        offered_group: GroupKey([offered_group; 32]),
    }
}

fn status(
    profile: &Profile,
    doc: &DocId,
    identity: &Identity,
    scope: IdentityScope,
) -> VerificationStatus {
    profile.verify(doc, Some(ProxyClaim { identity, scope }))
}

#[test]
fn a_profile_carries_unknown_fields_and_attestations() {
    assert_eq!(Profile::ID, "org.example.daybook.profile");
    assert_eq!(
        DidKeyAttestation::ID,
        "org.example.daybook.profile.didKeyAttestation"
    );
    let doc = DocId::new([3; 32]);

    let legacy = carry::<Profile>(
        json!({"displayName": "Alice", "didClaim": "did:plc:alice"}),
        &[],
    );
    assert_eq!(legacy.display_name.as_deref(), Some("Alice"));
    assert_eq!(legacy.extra["didClaim"], "did:plc:alice");
    assert_eq!(legacy.verify(&doc, None), VerificationStatus::Claimed);
    assert_eq!(
        serde_json::to_value(serde_json::from_value::<Profile>(json!({})).unwrap()).unwrap(),
        json!({})
    );

    let attestation = json!({
        "did": ZERO_SEED_DID, "subject": attestation_subject(&doc), "signature": "sig"
    });
    carry::<DidKeyAttestation>(attestation.clone(), &["/subject"]);
    let mut member = attestation;
    member["$type"] = json!(DidKeyAttestation::ID);
    member["future"] = json!([1]);
    let known = carry::<Profile>(json!({"attestation": member}), &["/attestation/subject"]);
    assert!(matches!(
        known.attestation,
        Some(ProfileAttestation::DidKey(_))
    ));

    let foreign = carry::<Profile>(
        json!({"attestation": {"$type": "org.example.daybook.profile.future", "data": [1, 2]}}),
        &[],
    );
    assert!(matches!(
        foreign.attestation,
        Some(ProfileAttestation::Unknown(_))
    ));
    assert_eq!(foreign.verify(&doc, None), VerificationStatus::Claimed);
}

#[test]
fn a_did_key_spells_an_ed25519_key_and_nothing_else() {
    let zero = Person::new(0).did();
    assert_eq!(zero.to_string(), ZERO_SEED_DID);
    assert_eq!(ZERO_SEED_DID.parse(), Ok(zero));

    let did = |bytes: &[u8]| format!("did:key:{}", utils_rs::hash::encode_base58_multibase(bytes));
    let with = |codec: &[u8], key: &[u8]| did(&[codec, key].concat());
    let key = zero.public_key();
    // A y coordinate with no x on the curve.
    let mut off_curve = [0; 32];
    off_curve[0] = 2;
    for (wrong, why) in [
        ("did:plc:alice".to_owned(), DidKeyError::Method),
        ("DID:KEY:z6Mk".to_owned(), DidKeyError::Method),
        ("did:key:".to_owned(), DidKeyError::Encoding),
        // Base32, a multibase the specification does not use.
        ("did:key:baaaa".to_owned(), DidKeyError::Encoding),
        (format!("{ZERO_SEED_DID}#key-1"), DidKeyError::Encoding),
        // secp256k1, and the bare key with no codec.
        (with(&[0xe7, 0x01], key), DidKeyError::Multicodec),
        (did(key), DidKeyError::Multicodec),
        (with(&ED25519_PUB, &key[..31]), DidKeyError::Length),
        (
            with(&ED25519_PUB, &[key, &key[..1]].concat()),
            DidKeyError::Length,
        ),
        (
            format!("did:key:z{}", "6".repeat(1 << 20)),
            DidKeyError::Length,
        ),
        (with(&ED25519_PUB, &off_curve), DidKeyError::Point),
    ] {
        assert_eq!(wrong.parse::<DidKey>(), Err(why), "{:.80}", wrong);
    }
}

/// The signed bytes are a wire format: another implementation has to make the same ones.
#[test]
fn the_signed_messages_are_the_documented_bytes() {
    let did = Person::new(0).did();
    let doc = DocId::new([3; 32]);
    assert_eq!(
        attestation_message(&did, &doc),
        format!(
            "daybook.profile.attestation.v1\0{ZERO_SEED_DID}\0dtxt:datum:{doc}/org.example.daybook.profile/main"
        )
        .into_bytes()
    );
    assert_eq!(
        bid(4).message(&did),
        format!(
            "daybook.identity.did.bid.v1\0{ZERO_SEED_DID}\0BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc\0{}",
            GroupKey([4; 32])
        )
        .into_bytes()
    );
    let member = IdentityScope::Member {
        drawer: DrawerId::new(GroupKey([5; 32])),
        proxy: GroupKey([4; 32]),
    };
    assert_eq!(
        member.message(&did),
        format!(
            "daybook.identity.did.v1\0{ZERO_SEED_DID}\0{}\0{}",
            GroupKey([5; 32]),
            GroupKey([4; 32])
        )
        .into_bytes()
    );
}

#[test]
fn one_key_over_both_the_document_and_the_proxy_verifies() {
    let alice = Person::new(1);
    let doc = DocId::new([3; 32]);
    let profile = alice.profile(&doc);
    assert_eq!(profile.verify(&doc, None), VerificationStatus::ProfileOnly);
    let member = IdentityScope::Member {
        drawer: DrawerId::new(GroupKey([5; 32])),
        proxy: GroupKey([4; 32]),
    };
    for scope in [bid(4), member] {
        assert_eq!(
            status(&profile, &doc, &alice.identity(scope), scope),
            VerificationStatus::Verified
        );
    }

    // Editing the name changes nothing that is signed.
    let mut renamed = profile;
    renamed.display_name = Some("Alice B".into());
    assert_eq!(
        status(&renamed, &doc, &alice.identity(bid(4)), bid(4)),
        VerificationStatus::Verified
    );
}

#[test]
fn an_attestation_holds_only_in_its_own_document_and_under_its_own_key() {
    let (alice, mallory) = (Person::new(1), Person::new(2));
    let (doc, other) = (DocId::new([3; 32]), DocId::new([4; 32]));
    let profile = alice.profile(&doc);
    // Alice's profile copied into Mallory's document.
    assert_eq!(profile.verify(&other, None), VerificationStatus::Invalid);

    let altered = |alter: fn(&mut DidKeyAttestation, &Person)| {
        let mut profile = profile.clone();
        let Some(ProfileAttestation::DidKey(attestation)) = &mut profile.attestation else {
            unreachable!()
        };
        alter(attestation, &mallory);
        profile.verify(&doc, None)
    };
    assert_eq!(altered(|_, _| ()), VerificationStatus::ProfileOnly);
    for wrong in [
        altered(|a, mallory| a.did = mallory.did().to_string()),
        altered(|a, _| a.signature.push('A')),
        altered(|a, _| a.signature = encode_b64url(&[0; 64])),
        altered(|a, mallory| a.signature = mallory.sign(b"something else")),
        altered(|a, _| {
            a.subject =
                DatumReference::parse("dtxt:datum:self/org.example.daybook.profile/main").unwrap();
        }),
    ] {
        assert_eq!(wrong, VerificationStatus::Invalid);
    }
    // This build can't check another method, so it can't find anything wrong with it either.
    assert_eq!(
        altered(|a, _| a.did = "did:plc:alice".into()),
        VerificationStatus::Claimed
    );
    // The copy cannot be fixed by naming the new document: the signature is over the old one.
    let mut moved = profile;
    let Some(ProfileAttestation::DidKey(attestation)) = &mut moved.attestation else {
        unreachable!()
    };
    attestation.subject = attestation_subject(&other);
    assert_eq!(moved.verify(&other, None), VerificationStatus::Invalid);
}

/// The neutral point is a public key under which the all-zero-scalar signature is valid for every
/// message. The check that is not strict accepts it.
#[test]
fn a_small_order_key_attests_nothing() {
    use ed25519_dalek::Verifier;

    let mut neutral = [0; 32];
    neutral[0] = 1;
    let did = DidKey::new(neutral).unwrap();
    let mut signature = [0; 64];
    signature[0] = 1;
    let doc = DocId::new([3; 32]);
    assert!(
        VerifyingKey::from_bytes(&neutral)
            .unwrap()
            .verify(
                &attestation_message(&did, &doc),
                &Signature::from_bytes(&signature)
            )
            .is_ok(),
        "the forgery this guards against"
    );
    let profile = Profile {
        display_name: None,
        attestation: Some(ProfileAttestation::DidKey(DidKeyAttestation {
            did: did.to_string(),
            subject: attestation_subject(&doc),
            signature: encode_b64url(&signature),
            extra: Default::default(),
        })),
        extra: Default::default(),
    };
    assert_eq!(profile.verify(&doc, None), VerificationStatus::Invalid);
}

#[test]
fn a_profile_is_not_the_proxys_without_a_proof_for_that_proxy() {
    let (alice, mallory) = (Person::new(1), Person::new(2));
    let doc = DocId::new([3; 32]);
    let profile = alice.profile(&doc);
    let judge = |identity: &Identity| status(&profile, &doc, identity, bid(9));
    let alices_did = alice.did().to_string();

    // Mallory points at Alice's profile from the bid of proxy 9. Alice's proof is for proxy 4, in
    // another invite, or for a drawer; Mallory's own key is not the profile's.
    let elsewhere = IdentityScope::Bid {
        target_commitment: [8; 32],
        offered_group: GroupKey([9; 32]),
    };
    for stolen in [
        alice.identity(bid(4)),
        alice.identity(elsewhere),
        alice.identity(IdentityScope::Member {
            drawer: DrawerId::new(GroupKey([7; 32])),
            proxy: GroupKey([9; 32]),
        }),
        mallory.identity(bid(9)),
        claim(
            alices_did.clone(),
            Some(mallory.sign(&bid(9).message(&alice.did()))),
        ),
        claim(alices_did.clone(), Some("not a signature".into())),
    ] {
        assert_eq!(judge(&stolen), VerificationStatus::Invalid, "{stolen:?}");
    }

    assert_eq!(
        judge(&claim("did:plc:alice".into(), None)),
        VerificationStatus::Claimed
    );

    // Nothing to check is not a failed check.
    let unknown: Identity = serde_json::from_value(json!({
        "method": {"$type": "org.example.identity.future"}, "alsoKnownAs": []
    }))
    .unwrap();
    for open in [claim(alices_did, None), unknown] {
        assert_eq!(judge(&open), VerificationStatus::ProfileOnly, "{open:?}");
    }
}
