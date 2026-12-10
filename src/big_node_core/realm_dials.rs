//! The realm dials this node keeps across restarts: a successful invite or admission dial writes
//! where one of the node's realm devices met its peer, so a reboot can reopen that session without
//! an operator re-dialing by hand (ADR 077, drawer MVP).
//!
//! A row is keyed by `(local, peer)` identifiers, the same key the peers service uses for its
//! slots: two realm devices of one node may dial the same peer independently, and one device may
//! record several peers. The address is stored as the endpoint-ticket text and the contact card as
//! lowercase base32, the spellings [`NodeTicket`](crate::peers::NodeTicket) already prints, so a row
//! reads back through the same parsers and no second encoding exists for the same value.

use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::Database;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;
use utils_rs::prelude::eyre::WrapErr as _;

use crate::peers::decode_contact_card;
use crate::peers::encode_contact_card;

pub(crate) mod sqlite {
    pub(crate) mod queries {
        include!("realm_dials/sqlite/gen.rs");
    }
}

/// Applies the dial table's migrations. Called once, when the peers service boots.
pub(crate) async fn initialize(sql: &Database) -> Res<()> {
    sql.apply_migrations(
        sqlite::queries::MIGRATION_TABLE,
        sqlite::queries::MIGRATIONS,
    )
    .await
    .wrap_err("applying the realm dial migrations")
}

/// One recorded dial, already read back into the values the peers service dials with.
pub(crate) struct Recorded {
    pub local: IndividualId,
    pub addr: iroh::EndpointAddr,
    pub card: keyhive_core::contact_card::ContactCard,
}

/// Every recorded dial, in `(local, peer)` order. A row that no longer parses is refused rather
/// than skipped: it is this node's own table, so a bad row is a bug, not untrusted input.
pub(crate) async fn load(sql: &Database) -> Res<Vec<Recorded>> {
    let rows = sqlite::queries::all_realm_dials(sql)
        .await
        .wrap_err("reading the recorded realm dials")?;
    rows.into_iter()
        .map(|row| {
            let local = identifier(&row.local_individual, "local individual")?;
            // The peer is the card's id, so the stored `peer_identifier` is only the primary key's
            // other half; reading the card is what the dial needs.
            let addr = row
                .endpoint_addr
                .parse::<iroh_tickets::endpoint::EndpointTicket>()
                .wrap_err("the recorded address is not an endpoint ticket")?
                .endpoint_addr()
                .clone();
            let card = decode_contact_card(&row.contact_card)?;
            Ok(Recorded {
                local: IndividualId::from(local),
                addr,
                card,
            })
        })
        .collect()
}

/// Reads one identifier column, which is this node's own hex, so a bad value is a bug.
fn identifier(text: &str, what: &str) -> Res<Identifier> {
    let bytes: [u8; 32] = data_encoding::HEXLOWER
        .decode(text.as_bytes())
        .wrap_err_with(|| format!("the {what} is not hex"))?
        .try_into()
        .map_err(|_| eyre::eyre!("the {what} is not 32 bytes"))?;
    Identifier::from_bytes(bytes).wrap_err_with(|| format!("the {what} is not a key"))
}

/// Records (or refreshes) the dial of `local` to the individual named by `card` at `addr`.
pub(crate) async fn remember(
    sql: &Database,
    local: IndividualId,
    addr: &iroh::EndpointAddr,
    card: &keyhive_core::contact_card::ContactCard,
) -> Res<()> {
    let endpoint = iroh_tickets::endpoint::EndpointTicket::from(addr.clone()).to_string();
    sqlite::queries::upsert_realm_dial(
        sql,
        data_encoding::HEXLOWER.encode(Identifier::from(local).as_bytes()),
        data_encoding::HEXLOWER.encode(Identifier::from(card.id()).as_bytes()),
        endpoint,
        encode_contact_card(card),
    )
    .await
    .wrap_err("recording the realm dial")?;
    Ok(())
}

/// Forgets every dial of `local` (`peer` is `None`), or only the dial to `peer`: the device is
/// gone or lost the standing that justified the session, or that one peer left the realm.
pub(crate) async fn forget(
    sql: &Database,
    local: IndividualId,
    peer: Option<Identifier>,
) -> Res<()> {
    let local = data_encoding::HEXLOWER.encode(Identifier::from(local).as_bytes());
    match peer {
        Some(peer) => {
            sqlite::queries::delete_realm_dial(
                sql,
                local,
                data_encoding::HEXLOWER.encode(peer.as_bytes()),
            )
            .await
            .wrap_err("forgetting a realm dial")?;
        }
        None => {
            sqlite::queries::delete_realm_dials_for(sql, local)
                .await
                .wrap_err("forgetting the realm dials")?;
        }
    }
    Ok(())
}
