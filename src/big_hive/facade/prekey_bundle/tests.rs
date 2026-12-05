use std::collections::BTreeMap;

use keyhive_codec::error::DecodeError;
use keyhive_codec::prefixed::encode_list;
use keyhive_codec::traits::Encode as _;
use keyhive_core::principal::active::archive::encode_key_pairs;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::individual::op::KeyOp;
use keyhive_core::principal::individual::op::SignedKeyOp;
use keyhive_core::principal::individual::op::add_key::AddKeyOp;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::share_key::ShareSecretKey;
use keyhive_crypto::signer::memory::MemorySigner;
use keyhive_crypto::verified::Verified;
use rand08::SeedableRng as _;

use super::PrekeyBundle;
use super::PrekeyBundleError;
use super::VERSION;

fn seeded_rng(seed: u64) -> rand_chacha::ChaCha20Rng {
    rand_chacha::ChaCha20Rng::seed_from_u64(seed)
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn mint_single_prekey_round_trips_and_derives_contact_card() {
    let mut rng = seeded_rng(42);
    let bundle = PrekeyBundle::mint_single_prekey(&mut rng);

    assert_eq!(bundle.prekey_count(), 1);
    let expected_signing = ed25519_dalek::SigningKey::from_bytes(&bundle.seed_bytes());
    assert_eq!(
        bundle.individual_id(),
        IndividualId::from(Identifier::from(&expected_signing)),
    );

    let card = bundle.contact_card();
    assert_eq!(card.id(), bundle.individual_id());

    let encoded = bundle.to_bytes();
    let decoded = PrekeyBundle::from_bytes(&encoded).expect("valid bundle decodes");
    assert_eq!(decoded, bundle);
    assert_eq!(decoded.individual_id(), bundle.individual_id());
    assert_eq!(decoded.seed_bytes(), bundle.seed_bytes());
    assert_eq!(decoded.contact_card(), card);
    assert_eq!(decoded.prekey_count(), 1);
    assert_eq!(decoded.to_bytes().as_slice(), encoded.as_slice());
}

#[test]
fn debug_redacts_seed_and_secret_keys() {
    let mut rng = seeded_rng(7);
    let bundle = PrekeyBundle::mint_single_prekey(&mut rng);
    let rendered = format!("{bundle:?}");

    assert!(rendered.contains("PrekeyBundle"));
    assert!(rendered.contains("individual_id"));
    assert!(rendered.contains("prekeys: 1"));

    let seed_hex = hex_of(&bundle.seed_bytes());
    assert!(
        !rendered.contains(&seed_hex),
        "Debug leaked signing seed hex: {rendered}"
    );
    assert!(
        !rendered.contains(&format!("{:?}", bundle.seed_bytes())),
        "Debug leaked signing seed array: {rendered}"
    );
    for (_, sk) in bundle.key_pairs_vec() {
        let sk_hex = hex_of(sk.as_slice());
        assert!(
            !rendered.contains(&sk_hex),
            "Debug leaked share secret key: {rendered}"
        );
    }
}

#[test]
fn from_bytes_rejects_wrong_version() {
    let mut rng = seeded_rng(11);
    let bundle = PrekeyBundle::mint_single_prekey(&mut rng);
    for bad_version in [0u8, 2, 255] {
        let mut bytes = bundle.to_bytes().to_vec();
        bytes[0] = bad_version;
        assert_eq!(
            PrekeyBundle::from_bytes(&bytes),
            Err(PrekeyBundleError::UnsupportedVersion(bad_version)),
        );
    }
}

#[test]
fn from_bytes_rejects_truncated_inputs() {
    let mut rng = seeded_rng(12);
    let bundle = PrekeyBundle::mint_single_prekey(&mut rng);
    let full = bundle.to_bytes();

    assert_eq!(
        PrekeyBundle::from_bytes(&[]),
        Err(PrekeyBundleError::Decode(DecodeError::UnexpectedEnd)),
    );
    for cut in [1, 16, 33, 34, 66, full.len() - 1] {
        let err = PrekeyBundle::from_bytes(&full[..cut]).expect_err("truncated input must fail");
        assert!(
            matches!(
                err,
                PrekeyBundleError::Decode(_) | PrekeyBundleError::Verify(_)
            ),
            "unexpected error at cut {cut}: {err:?}"
        );
    }
}

#[test]
fn from_bytes_rejects_trailing_bytes() {
    let mut rng = seeded_rng(13);
    let bundle = PrekeyBundle::mint_single_prekey(&mut rng);
    let mut bytes = bundle.to_bytes().to_vec();
    bytes.push(0x00);

    assert_eq!(
        PrekeyBundle::from_bytes(&bytes),
        Err(PrekeyBundleError::Decode(DecodeError::TrailingBytes)),
    );
}

#[test]
fn from_bytes_rejects_mismatched_seed() {
    let mut rng = seeded_rng(14);
    let alice = PrekeyBundle::mint_single_prekey(&mut rng);
    let bob = PrekeyBundle::mint_single_prekey(&mut rng);

    let mut bytes = alice.to_bytes().to_vec();
    bytes[1..33].copy_from_slice(&bob.seed_bytes());

    assert_eq!(
        PrekeyBundle::from_bytes(&bytes),
        Err(PrekeyBundleError::MismatchedSeed {
            expected: bob.individual_id(),
            issuer: alice.individual_id(),
        }),
    );
}

#[test]
fn from_bytes_rejects_missing_secret_key_for_active_prekey() {
    let mut rng = seeded_rng(15);
    let seed = [9u8; 32];
    let signing = ed25519_dalek::SigningKey::from_bytes(&seed);
    let signer = MemorySigner(signing);

    let active_sk = ShareSecretKey::generate(&mut rng);
    let active_pk = active_sk.share_key();
    let op = Verified::sign_sync(
        &AddKeyOp {
            share_key: active_pk,
        },
        &signer,
    )
    .unwrap();
    let signed_op = SignedKeyOp::from(KeyOp::Add(op));

    let unrelated_sk = ShareSecretKey::generate(&mut rng);
    let mut wrong_pairs = BTreeMap::new();
    wrong_pairs.insert(unrelated_sk.share_key(), unrelated_sk);

    for pairs in [BTreeMap::new(), wrong_pairs] {
        let mut raw = vec![VERSION];
        raw.extend_from_slice(&seed);
        raw.extend_from_slice(&encode_key_pairs(&pairs));
        encode_list([&signed_op], &mut raw);

        assert_eq!(
            PrekeyBundle::from_bytes(&raw),
            Err(PrekeyBundleError::MissingSecretKey(active_pk)),
        );
    }
}

#[test]
fn from_bytes_rejects_mismatched_share_key_and_empty_prekeys() {
    let mut rng = seeded_rng(16);
    let seed = [5u8; 32];
    let signing = ed25519_dalek::SigningKey::from_bytes(&seed);
    let signer = MemorySigner(signing);

    let sk_a = ShareSecretKey::generate(&mut rng);
    let sk_b = ShareSecretKey::generate(&mut rng);
    let pk_a = sk_a.share_key();
    let op = Verified::sign_sync(&AddKeyOp { share_key: pk_a }, &signer).unwrap();
    let signed_op = SignedKeyOp::from(KeyOp::Add(op));

    // Manually encode 1 key-pair entry where pk_a is paired with sk_b.
    let mut bad_pair_bytes = vec![VERSION];
    bad_pair_bytes.extend_from_slice(&seed);
    keyhive_codec::prefixed::encode_len(1, &mut bad_pair_bytes);
    bad_pair_bytes.extend_from_slice(pk_a.encode().as_bytes());
    bad_pair_bytes.extend_from_slice(sk_b.as_slice());
    encode_list([&signed_op], &mut bad_pair_bytes);

    assert_eq!(
        PrekeyBundle::from_bytes(&bad_pair_bytes),
        Err(PrekeyBundleError::MismatchedShareKey(pk_a)),
    );

    // Valid key pair map, but empty SignedKeyOp list.
    let mut valid_pairs = BTreeMap::new();
    valid_pairs.insert(pk_a, sk_a);
    let mut empty_ops_bytes = vec![VERSION];
    empty_ops_bytes.extend_from_slice(&seed);
    empty_ops_bytes.extend_from_slice(&encode_key_pairs(&valid_pairs));
    encode_list(std::iter::empty::<&SignedKeyOp>(), &mut empty_ops_bytes);

    assert_eq!(
        PrekeyBundle::from_bytes(&empty_ops_bytes),
        Err(PrekeyBundleError::EmptyPrekeys),
    );
}
