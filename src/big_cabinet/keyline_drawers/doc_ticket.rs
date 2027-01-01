//! Following a [`DocTicket`] that points at a document in another drawer.
//!
//! A ticket is another person's word, and so is everything it leads to. A ticket that cannot be
//! followed is an ordinary answer ([`Unread`]) and not an error, so one bad ticket hides one
//! document and not the list it is in. Only a failure of our own hive is an error.
//!
//! This layer is neutral to what the target document holds: callers read whatever datums they care
//! about through generic reads after following the ticket.

use std::time::Duration;

use automerge::Automerge;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::doc_ticket::DocAccess;
use big_cabinet_core::doc_ticket::DocTicket;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::invite::decode_b64url;
use big_hive::PrekeyBundle;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::descriptor_doc;
use super::dialer::Contact;
use super::host::HostError;
use super::host::KeylineDrawers;
use super::invites::HOST_WAIT;
use super::invites::InviteHostError;
use super::invites::doc_ops::edit_hydrated;
use super::invites::doc_ops::read_datum;
use super::invites::doc_ops::read_hydrated;
use super::invites::doc_ops::write_datum;
use super::invites::document::contact;
use super::invites::document::reference;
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

/// The slot of the `index`th node of the ticket at `slot`.
pub(super) fn node_slot(slot: &str, index: usize) -> String {
    format!("{slot}:{index}")
}

/// `ticket` as it is written at `slot`, with its `nodes` routes beside it in the same document.
pub(super) fn ticket_at(slot: &str, ticket: DocTicket, nodes: usize) -> DocTicket {
    let via = (0..nodes)
        .map(|index| reference::<NodeTicket>(&node_slot(slot, index)))
        .collect();
    DocTicket { via, ..ticket }
}

/// Why a document could not be followed through its ticket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unread {
    /// It is not held here, and nothing was dialed.
    NotHeld,
    /// Nobody was named that serves it, or this build does not know how to follow the ticket.
    NoRoute,
    /// No node that serves it answered.
    Unreachable,
    /// A node answered and the documents did not arrive in time.
    TimedOut,
    /// The ticket, or what it led to, is wrong.
    Invalid,
}

/// Whether reading a ticket may use the network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    /// Answer from what is held. A list reads its rows this way, because a profile's node may be
    /// offline.
    Held,
    /// Fetch what is missing or marked stale, for up to a minute.
    Fetch,
    /// Pull from a serving node even when the document is already held and not marked stale.
    Refresh,
}

/// Why a ticket cannot be followed.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum TicketError {
    #[error("this build does not know the ticket's access")]
    UnknownAccess,
    #[error("{0}")]
    Malformed(String),
}

impl From<String> for TicketError {
    fn from(why: String) -> Self {
        Self::Malformed(why)
    }
}

/// A ticket checked and decoded, with its routes read from the document that holds it.
struct Ticket {
    drawer: DrawerId,
    doc: DocId,
    reader: PrekeyBundle,
    via: Vec<Contact>,
}

impl Ticket {
    /// Read the ticket at `slot` and the nodes it names from one snapshot of `holder`. A route must
    /// be a datum of `holder` itself: the writer of a ticket must not be able to make this node read
    /// and dial from another document it holds.
    fn read(holder: &Automerge, slot: &str) -> Result<Self, TicketError> {
        let ticket: DocTicket =
            read_datum(holder, slot)?.ok_or_else(|| "no such ticket".to_owned())?;
        let DocAccess::PrekeyBundle(access) = &ticket.access else {
            return Err(TicketError::UnknownAccess);
        };
        if access.bundle.len() > MAX_BUNDLE || ticket.via.len() > MAX_VIA {
            return Err("oversized ticket".to_owned().into());
        }
        let bundle = decode_b64url(&access.bundle).map_err(|error| error.to_string())?;
        let reader = PrekeyBundle::from_bytes(&bundle).map_err(|error| error.to_string())?;
        for doc in [&ticket.drawer.doc(), &ticket.doc] {
            crate::hive::document_id(doc).map_err(|_| format!("{doc} is not a document"))?;
        }
        let via = ticket
            .via
            .iter()
            .map(|node| contact(&resolve::<NodeTicket>(holder, node)?))
            .collect::<Result<_, String>>()?;
        Ok(Self {
            drawer: ticket.drawer,
            doc: ticket.doc,
            reader,
            via,
        })
    }
}

impl KeylineDrawers {
    /// Write a [`DocTicket`] and its [`NodeTicket`] routes into `member`'s verified member
    /// document of `drawer` at `slot`, signed by the acting device. Only the member controlling
    /// that document holds `Edit` on it; managers and other members are rejected.
    pub async fn write_member_doc_ticket(
        &self,
        drawer: DrawerId,
        member: GroupKey,
        slot: &str,
        ticket: DocTicket,
        nodes: Vec<NodeTicket>,
    ) -> Result<DocId, HostError> {
        let open = self.open_drawer(drawer).await?;
        let doc = open
            .member_doc(member)
            .await?
            .ok_or_else(|| InviteHostError::Failed("member has no member document".into()))?;
        let document = crate::hive::document_id(&doc)?;
        let device = open.acting().device;
        if self
            .hive()
            .agent_access_on(Identifier::from(device), Identifier::from(document))
            .await
            < Some(Power::Edit)
        {
            return Err(InviteHostError::Failed(
                "acting device lacks Edit on the member document".into(),
            )
            .into());
        }
        let slot = slot.to_owned();
        let ticket = ticket_at(&slot, ticket, nodes.len());
        edit_hydrated(self.hive(), &doc, device, move |tx| {
            write_datum(tx, &slot, &ticket)?;
            for (index, node) in nodes.iter().enumerate() {
                write_datum(tx, &node_slot(&slot, index), node)?;
            }
            Ok(())
        })
        .await?;
        Ok(doc)
    }

    /// Resolve and verify `member`'s member document in `drawer`, then follow the [`DocTicket`]
    /// at `slot` of that member document and return the verified target [`DocId`].
    pub async fn follow_member_doc_ticket(
        &self,
        drawer: DrawerId,
        member: GroupKey,
        slot: &str,
        reach: Reach,
    ) -> Result<Result<DocId, Unread>, HostError> {
        self.follow_member_doc_ticket_within(drawer, member, slot, reach, HOST_WAIT)
            .await
    }

    async fn follow_member_doc_ticket_within(
        &self,
        drawer: DrawerId,
        member: GroupKey,
        slot: &str,
        reach: Reach,
        wait: Duration,
    ) -> Result<Result<DocId, Unread>, HostError> {
        let open = self.open_drawer(drawer).await?;
        let Some(doc) = open.member_doc(member).await? else {
            return Ok(Err(Unread::NotHeld));
        };
        self.follow_doc_ticket_within(&doc, slot, reach, wait).await
    }

    /// Follow the [`DocTicket`] at `slot` of `holder`, verify its drawer/descriptor/rooting and
    /// reader standing, and return the target [`DocId`]. `holder` is a document this node already
    /// reads.
    pub async fn follow_doc_ticket(
        &self,
        holder: &DocId,
        slot: &str,
        reach: Reach,
    ) -> Result<Result<DocId, Unread>, HostError> {
        self.follow_doc_ticket_within(holder, slot, reach, HOST_WAIT)
            .await
    }

    async fn follow_doc_ticket_within(
        &self,
        holder: &DocId,
        slot: &str,
        reach: Reach,
        wait: Duration,
    ) -> Result<Result<DocId, Unread>, HostError> {
        let unread = |why: Unread, reason: &dyn std::fmt::Display| {
            tracing::info!(%holder, slot, ?why, %reason, "the document of a ticket was not followed");
            Ok(Err(why))
        };
        let owned = slot.to_owned();
        let ticket = match read_hydrated(self.hive(), holder, move |doc| {
            Ok(Ticket::read(doc, &owned))
        })
        .await?
        {
            Some(Ok(ticket)) => ticket,
            Some(Err(error @ TicketError::UnknownAccess)) => {
                return unread(Unread::NoRoute, &error);
            }
            Some(Err(error @ TicketError::Malformed(_))) => return unread(Unread::Invalid, &error),
            None => return unread(Unread::NotHeld, &"the ticket's own document is not held"),
        };
        let ask = SharedDoc {
            reader: &ticket.reader,
            drawer: ticket.drawer,
            doc: &ticket.doc,
            main: None,
            via: &ticket.via,
            wait,
        };
        let fetched = match reach {
            Reach::Held => match ask.held(self.hive()).await? {
                Some(held) => held,
                // Not fetched yet, which is no news on every read of a list.
                None => return Ok(Err(Unread::NotHeld)),
            },
            Reach::Fetch | Reach::Refresh => {
                match ask.fetch_with(self, reach == Reach::Refresh).await {
                    Ok(fetched) => fetched,
                    Err(FetchError::Host(error)) => return Err(error),
                    Err(error @ FetchError::NoRoute) => return unread(Unread::NoRoute, &error),
                    Err(error @ FetchError::Unreachable(_)) => {
                        return unread(Unread::Unreachable, &error);
                    }
                    Err(error @ FetchError::TimedOut) => return unread(Unread::TimedOut, &error),
                }
            }
        };
        if let Err(reason) = self.check_ticket(&ticket, &fetched).await? {
            return unread(Unread::Invalid, &reason);
        }
        Ok(Ok(ticket.doc))
    }

    /// Whether the ticket's drawer, descriptor and document belong together, and its reader reads
    /// them. `Err` says why not.
    async fn check_ticket(
        &self,
        ticket: &Ticket,
        fetched: &Fetched,
    ) -> Result<Result<(), &'static str>, HostError> {
        let hive = self.hive();
        let descriptor = read_hydrated(hive, &ticket.drawer.doc(), |doc| {
            Ok(descriptor_doc::read(doc))
        })
        .await?;
        if !matches!(descriptor, Some(Ok(Some(found))) if found.drawer.0 == fetched.node.to_bytes())
        {
            return Ok(Err(
                "the descriptor states another drawer than its owners do",
            ));
        }
        let node = |doc: &DocId| {
            Identifier::from(crate::hive::document_id(doc).expect("the ticket's ids were checked"))
        };
        // Only the document's own key can sign a delegation of it to the drawer that is issued by the
        // document itself, and it does so when the document is founded. Any member can share a
        // document into a drawer, and that is not the same.
        let doc = node(&ticket.doc);
        let rooted = hive.delegations_about(&[doc]).await[&doc]
            .iter()
            .any(|grant| {
                grant.issuer == doc && grant.audience == fetched.node && grant.conveys.is_some()
            });
        if !rooted {
            return Ok(Err("the document is not rooted in the ticket's drawer"));
        }
        // The hive reads a document if any of its individuals can. A ticket gives what its own
        // reader can read, and not another document this node holds by other means.
        for doc in [doc, node(&ticket.drawer.doc())] {
            let reader = Identifier::from(fetched.reader);
            if hive.standing(doc, &[reader]).await[0] < Some(Power::Read) {
                return Ok(Err("the ticket's reader cannot read its document"));
            }
        }
        Ok(Ok(()))
    }
}
