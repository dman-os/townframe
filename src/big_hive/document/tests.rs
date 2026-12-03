//! Tests of [`Document`]. The laws are in the [parent module](super); each law test below is
//! named after its number and checks it against the naive [`oracle::World`]. The whole-machine
//! simulation, which is where the laws meet crashes and disorder, is [`super::sim`].

use super::*;

mod conformance;
mod invariants;
mod laws;
pub(crate) mod oracle;

/// The individual the tests and simulations call writer `n`: the machine reads nothing of it but
/// its identity.
pub(crate) fn writer(n: u8) -> keyhive_core::principal::individual::id::IndividualId {
    keyhive_core::principal::individual::id::IndividualId::from(
        keyhive_crypto::identifier::Identifier::from(&ed25519_dalek::SigningKey::from_bytes(
            &[n.wrapping_add(1); 32],
        )),
    )
}
