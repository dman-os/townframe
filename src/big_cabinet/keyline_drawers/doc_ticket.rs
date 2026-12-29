//! Reading a profile through the [`DocTicket`] that points at it (ADR
//! `key-dids-and-a-referenced-profile-document`).
//!
//! A ticket is another person's word, and so is everything it leads to. A ticket that cannot be
//! followed is an ordinary answer ([`VerificationStatus::Unavailable`]) and not an error, so one bad
//! ticket hides one profile and not the list it is in. Only a failure of our own hive is an error.

use std::time::Duration;

use automerge::Automerge;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc_ticket::DocAccess;
use big_cabinet_core::doc_ticket::DocTicket;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::invite::decode_b64url;
use big_cabinet_core::profile::Profile;
use big_cabinet_core::profile::ProxyClaim;
use big_cabinet_core::profile::VerificationStatus;
use big_cabinet_core::text::TITLE;
use big_cabinet_core::text::TextDatum;
use big_hive::PrekeyBundle;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::descriptor_doc;
use super::dialer::Contact;
use super::host::HostError;
use super::host::KeylineDrawers;
use super::invites::HOST_WAIT;
use super::invites::doc_ops::read_datum;
use super::invites::doc_ops::read_hydrated;
use super::invites::document::contact;
use super::invites::document::resolve;
use super::shared_reader::FetchError;
use super::shared_reader::Fetched;
use super::shared_reader::SharedDoc;

#[cfg(test)]
#[path = "doc_ticket_tests.rs"]
mod tests;

/// The most nodes a ticket may name.
pub(super) const MAX_VIA: usize = 8;
/// The longest encoded reader bundle. One with a single prekey is a few hundred bytes.
const MAX_BUNDLE: usize = 8192;

/// A profile as it is shown beside a realm proxy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileReading {
    pub status: VerificationStatus,
    /// The name the profile gives, which is only as good as `status`. `None` if it gives none or
    /// is unavailable.
    pub display_name: Option<String>,
}

impl ProfileReading {
    /// A name somebody wrote down, with nothing to check it by.
    pub(super) fn claimed(display_name: String) -> Self {
        Self {
            status: VerificationStatus::Claimed,
            display_name: Some(display_name),
        }
    }

    const UNAVAILABLE: Self = Self {
        status: VerificationStatus::Unavailable,
        display_name: None,
    };
}

/// Whether reading a ticket may use the network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    /// Answer from what is held. A list reads its rows this way, because a profile's node may be
    /// offline.
    Held,
    /// Fetch what is missing, for up to a minute.
    Fetch,
}

/// A ticket checked and decoded, with its routes read from the document that holds it.
struct Ticket {
    drawer: DrawerId,
    descriptor: Option<DocId>,
    doc: DocId,
    reader: PrekeyBundle,
    via: Vec<Contact>,
}

impl Ticket {
    /// Read the ticket at `slot` and the nodes it names from one snapshot of `holder`. A route must
    /// be a datum of `holder` itself: the writer of a ticket must not be able to make this node read
    /// and dial from another document it holds.
    fn read(holder: &Automerge, slot: &str) -> Result<Self, String> {
        let ticket: DocTicket = read_datum(holder, slot)?.ok_or("no such ticket")?;
        let DocAccess::PrekeyBundle(access) = &ticket.access else {
            return Err("this build does not know the ticket's access".into());
        };
        if access.bundle.len() > MAX_BUNDLE || ticket.via.len() > MAX_VIA {
            return Err("oversized ticket".into());
        }
        let bundle = decode_b64url(&access.bundle).map_err(|error| error.to_string())?;
        let reader = PrekeyBundle::from_bytes(&bundle).map_err(|error| error.to_string())?;
        for doc in ticket.descriptor.iter().chain([&ticket.doc]) {
            crate::hive::document_id(doc).map_err(|_| format!("{doc} is not a document"))?;
        }
        let via = ticket
            .via
            .iter()
            .map(|node| contact(&resolve::<NodeTicket>(holder, node)?))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            drawer: ticket.drawer,
            descriptor: ticket.descriptor,
            doc: ticket.doc,
            reader,
            via,
        })
    }
}

/// The name a profile document gives its owner: its title, or what `profile` itself says if the
/// document has none, as one written before titles does.
fn display_name(doc: &Automerge, profile: &Profile) -> Option<String> {
    let title = read_datum::<TextDatum>(doc, TITLE).unwrap_or_else(|error| {
        tracing::info!(error, "ignoring the malformed title of a profile");
        None
    });
    title
        .map(|title| title.value)
        .filter(|title| !title.is_empty())
        .or_else(|| profile.display_name.clone())
}

impl KeylineDrawers {
    /// Read the profile that the [`DocTicket`] at `slot` of `holder` points at, and judge it as the
    /// one of `proxy`. `holder` is a document this node already reads.
    pub async fn read_profile_ticket(
        &self,
        holder: &DocId,
        slot: &str,
        proxy: Option<ProxyClaim<'_>>,
        reach: Reach,
    ) -> Result<ProfileReading, HostError> {
        self.read_profile_ticket_within(holder, slot, proxy, reach, HOST_WAIT)
            .await
    }

    async fn read_profile_ticket_within(
        &self,
        holder: &DocId,
        slot: &str,
        proxy: Option<ProxyClaim<'_>>,
        reach: Reach,
        wait: Duration,
    ) -> Result<ProfileReading, HostError> {
        let unavailable = |reason: &dyn std::fmt::Display| {
            tracing::info!(%holder, slot, %reason, "the profile of a ticket is unavailable");
            Ok(ProfileReading::UNAVAILABLE)
        };
        let owned = slot.to_owned();
        let ticket = match read_hydrated(self.hive(), holder, move |doc| {
            Ok(Ticket::read(doc, &owned))
        })
        .await?
        {
            Some(Ok(ticket)) => ticket,
            Some(Err(reason)) => return unavailable(&reason),
            None => return unavailable(&"the document that holds the ticket is not held"),
        };
        let ask = SharedDoc {
            reader: &ticket.reader,
            drawer: ticket.drawer,
            descriptor: ticket.descriptor.as_ref(),
            doc: &ticket.doc,
            main: DatumKey::from_text(Profile::ID, "main").expect("the profile key is valid"),
            via: &ticket.via,
            wait,
        };
        let fetched = match reach {
            Reach::Held => match ask.held(self.hive()).await? {
                Some(held) => held,
                // Not fetched yet, which is no news on every read of a list.
                None => return Ok(ProfileReading::UNAVAILABLE),
            },
            Reach::Fetch => match ask.fetch(self).await {
                Ok(fetched) => fetched,
                Err(FetchError::Host(error)) => return Err(error),
                Err(reason) => return unavailable(&reason),
            },
        };
        if let Err(reason) = self.check_ticket(&ticket, &fetched).await? {
            return unavailable(&reason);
        }
        let read = read_hydrated(self.hive(), &ticket.doc, |doc| {
            Ok(read_datum::<Profile>(doc, "main").map(|profile| {
                profile.map(|profile| {
                    let name = display_name(doc, &profile);
                    (profile, name)
                })
            }))
        })
        .await?;
        let (profile, display_name) = match read {
            Some(Ok(Some(read))) => read,
            Some(Err(reason)) => return unavailable(&reason),
            Some(Ok(None)) | None => return unavailable(&"the document holds no profile"),
        };
        Ok(ProfileReading {
            status: profile.verify(&ticket.doc, proxy),
            display_name,
        })
    }

    /// Whether the ticket's drawer, descriptor and document belong together, and its reader reads
    /// them. `Err` says why not.
    async fn check_ticket(
        &self,
        ticket: &Ticket,
        fetched: &Fetched,
    ) -> Result<Result<(), &'static str>, HostError> {
        let hive = self.hive();
        let descriptor = read_hydrated(hive, &fetched.descriptor, |doc| {
            Ok(descriptor_doc::read(doc))
        })
        .await?;
        if !matches!(descriptor, Some(Ok(Some(found))) if found.drawer_id() == ticket.drawer) {
            return Ok(Err("the descriptor does not name the ticket's drawer"));
        }
        let node = |doc: &DocId| {
            Identifier::from(crate::hive::document_id(doc).expect("the ticket's ids were checked"))
        };
        // Only the document's own key can sign a delegation of it to the drawer that is issued by the
        // document itself, and it does so when the document is founded. Any member can share a
        // document into a drawer, and that is not the same.
        let doc = node(&ticket.doc);
        let drawer = Identifier::from_bytes(ticket.drawer.node().0).ok();
        let rooted = hive.delegations_about(&[doc]).await[&doc]
            .iter()
            .any(|grant| {
                grant.issuer == doc && Some(grant.audience) == drawer && grant.conveys.is_some()
            });
        if !rooted {
            return Ok(Err("the document is not rooted in the ticket's drawer"));
        }
        // The hive reads a document if any of its individuals can. A ticket gives what its own
        // reader can read, and not another document this node holds by other means.
        for doc in [doc, node(&fetched.descriptor)] {
            let reader = Identifier::from(fetched.reader);
            if hive.standing(doc, &[reader]).await[0] < Some(Power::Read) {
                return Ok(Err("the ticket's reader cannot read its document"));
            }
        }
        Ok(Ok(()))
    }
}
