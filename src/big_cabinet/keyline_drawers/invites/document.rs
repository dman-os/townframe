//! A bulletin and a bid each carry their referenced datums in the same document.
//! Resolve against one snapshot: a link holder must not be able to turn a foreign
//! reference into a read of unrelated local data.
use automerge::Automerge;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::anchoring::Accepts;
use big_cabinet_core::anchoring::AnchorOffer;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc_ticket::DocTicket;
use big_cabinet_core::profile::Profile;
use serde::de::DeserializeOwned;

use super::*;
use crate::keyline_drawers::own_profile::PresentedProfile;
use crate::keyline_drawers::own_profile::node_slot;
use crate::keyline_drawers::own_profile::ticket_at;

pub(in crate::keyline_drawers) fn reference<T: DatumMember>(slot: &str) -> DatumReference {
    DatumReference::new(
        ReferenceDocId::SelfDoc,
        DatumKey::from_text(T::ID, slot).unwrap(),
    )
}

pub(in crate::keyline_drawers) fn resolve<T: DatumMember + DeserializeOwned>(
    doc: &Automerge,
    r: &DatumReference,
) -> Result<T, String> {
    if r.document() != &ReferenceDocId::SelfDoc
        || !r.heads().is_empty()
        || r.key().tag().as_str() != T::ID
    {
        return Err(format!("expected a local {} reference", T::ID));
    }
    let slot = std::str::from_utf8(r.key().slot_bytes()).map_err(|e| e.to_string())?;
    read_datum(doc, slot)?.ok_or_else(|| format!("missing {}", r.key()))
}

pub(in crate::keyline_drawers) fn node(card: &[u8], addresses: &[DnodeAddress]) -> NodeTicket {
    NodeTicket {
        contact_card: encode_b64url(card),
        addresses: addresses.iter().map(ToString::to_string).collect(),
        extra: Default::default(),
    }
}

pub(in crate::keyline_drawers) fn contact(node: &NodeTicket) -> Result<Contact, String> {
    if node.addresses.len() > 8
        || node.addresses.iter().any(|s| s.len() > 8192)
        || node.contact_card.len() > 65536
    {
        return Err("oversized invite contact".into());
    }
    let card = decode_b64url(&node.contact_card).map_err(|e| e.to_string())?;
    ContactCard::from_bytes(&card).map_err(|e| e.to_string())?;
    let addresses = node
        .addresses
        .iter()
        .map(|s| s.parse::<DnodeAddress>().map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Contact { card, addresses })
}

pub(super) struct Routes {
    pub usher: Contact,
    pub hosts: Vec<Contact>,
    pub collect: Vec<Contact>,
}

impl Routes {
    pub fn read(doc: &Automerge, invite: &Invite) -> Result<Self, String> {
        let resolve_node = |r: &DatumReference| contact(&resolve(doc, r)?);
        let usher = resolve_node(&invite.usher)?;
        let mut hosts = vec![];
        if invite.bid_at.len() > 8 || invite.collect_at.len() > 32 {
            return Err("too many destinations".into());
        }
        for r in &invite.bid_at {
            let offer: AnchorOffer = resolve(doc, r)?;
            if offer.contact.is_some()
                || offer.accepts != Accepts::Anyone
                || offer.nodes.is_empty()
                || offer.nodes.len() > 8
            {
                return Err("not a public anchor offer".into());
            }
            for node in &offer.nodes {
                hosts.push(resolve_node(node)?);
            }
        }
        let collect = invite
            .collect_at
            .iter()
            .map(resolve_node)
            .collect::<Result<Vec<_>, _>>()?;
        if hosts.is_empty() == usher.addresses.is_empty()
            || collect.is_empty()
            || hosts.iter().chain(&collect).any(|c| c.addresses.is_empty())
            || (!hosts.is_empty() && invite.expires_at.is_none())
        {
            return Err("incomplete invite routes".into());
        }
        Ok(Self {
            usher,
            hosts,
            collect,
        })
    }
}

pub(super) fn collection_refs(nodes: &[NodeTicket]) -> Vec<DatumReference> {
    (0..nodes.len())
        .map(|i| reference::<NodeTicket>(&format!("collect-{i}")))
        .collect()
}

/// Only the creating manager refreshes these copies. A simultaneous close
/// must win over this read-modify-write; on a head change the next wake
/// re-reads both the record and the bulletin.
pub(super) async fn refresh_collection(
    drawers: &KeylineDrawers,
    record: &InviteRecord,
    selected: Vec<NodeTicket>,
) -> Result<(), HostError> {
    use big_hive::DocEdit;
    use big_hive::OpenOptions;
    use big_hive::Plan;
    use big_hive::coordinator::PlanError;
    use big_hive::document::Rejected;
    let Some(Some((mut invite, heads))) =
        read_hydrated(drawers.hive(), &record.invite_doc, |doc| {
            Ok(read_datum::<Invite>(doc, "main")?.map(|invite| (invite, doc.get_heads())))
        })
        .await?
    else {
        return Ok(());
    };
    if invite.status != InviteDocStatus::Open
        || invite.target_commitment != record.target_commitment
    {
        return Ok(());
    }
    let owner = usher::decode_bundle(&record.owner_device_bundle)?.individual_id();
    let id = crate::hive::document_id(&record.invite_doc)?;
    let handle = drawers
        .hive()
        .get_doc(&id, OpenOptions::default())
        .await
        .map_err(|_| failed("hive draining"))?;
    let mut plan = Plan::<_, InviteHostError>::new(drawers.hive());
    plan.edit(
        &handle,
        owner,
        DocEdit::new(move |tx| {
            let references = collection_refs(&selected);
            if references != invite.collect_at {
                invite.collect_at = references;
                write_datum(tx, "main", &invite).expect("the validated invite is writable");
            }
            for (i, node) in selected.iter().enumerate() {
                write_datum(tx, &format!("collect-{i}"), node)
                    .expect("the verified node is writable");
            }
            Ok(())
        })
        .if_heads(heads),
    );
    match drawers.hive().write_docs(plan).await {
        Ok(_)
        | Err(PlanError::Refused {
            why: Rejected::HeadsMoved { .. },
            ..
        }) => Ok(()),
        Err(e) => Err(failed(format!("invitation refresh: {e:?}")).into()),
    }
}

pub(super) fn bulletin(
    invite: &Invite,
    usher: NodeTicket,
    host: Option<&Contact>,
    nodes: &[NodeTicket],
) -> Result<Automerge, String> {
    let mut doc = stage_datum("main", invite)?;
    let mut tx = doc.transaction();
    write_datum(&mut tx, "usher", &usher)?;
    if let Some(host) = host {
        write_datum(&mut tx, "host", &node(&host.card, &host.addresses))?;
        write_datum(
            &mut tx,
            "bids",
            &AnchorOffer {
                contact: None,
                nodes: vec![reference::<NodeTicket>("host")],
                accepts: Accepts::Anyone,
                limits: hosting::LIMITS,
                extra: Default::default(),
            },
        )?;
    }
    for (i, node) in nodes.iter().enumerate() {
        write_datum(&mut tx, &format!("collect-{i}"), node)?;
    }
    tx.commit();
    Ok(doc)
}

/// The slot of the profile ticket in a bid.
pub(super) const BID_PROFILE: &str = "profile";

#[expect(
    clippy::too_many_arguments,
    reason = "a bid document takes all published bid fields explicitly"
)]
pub(super) fn bid(
    params: SubmitInviteBid,
    presented: Option<PresentedProfile>,
    offered_group: GroupKey,
    member_doc: DocId,
    member_doc_proof: Vec<String>,
    device: ContactCard,
    proof: Vec<String>,
    expires_at: Option<Timestamp>,
    addresses: &[DnodeAddress],
) -> Result<Automerge, String> {
    let identity = match &presented {
        Some(presented) => Some(presented.identity.clone()),
        None => params.identity,
    };
    let mut doc = stage_datum(
        "main",
        &InviteBid {
            kind: InviteKind::DrawerInvite,
            offered_group,
            member_doc,
            member_doc_proof,
            proof,
            node: reference::<NodeTicket>("device"),
            profile: match (&presented, &params.display_name) {
                (Some(_), _) => Some(reference::<DocTicket>(BID_PROFILE)),
                (None, Some(_)) => Some(reference::<Profile>("display")),
                (None, None) => None,
            },
            identity: identity
                .as_ref()
                .map(|_| reference::<big_cabinet_core::anchoring::Identity>("claim")),
            expires_at,
            extra: Default::default(),
        },
    )?;
    let mut tx = doc.transaction();
    write_datum(&mut tx, "device", &node(&device.to_bytes(), addresses))?;
    if let Some(name) = params.display_name {
        write_datum(
            &mut tx,
            "display",
            &Profile {
                display_name: Some(name),
                attestation: None,
                extra: Default::default(),
            },
        )?;
    }
    if let Some(identity) = identity {
        write_datum(&mut tx, "claim", &identity)?;
    }
    if let Some(presented) = presented {
        let ticket = ticket_at(BID_PROFILE, presented.ticket, presented.nodes.len());
        write_datum(&mut tx, BID_PROFILE, &ticket)?;
        for (index, node) in presented.nodes.iter().enumerate() {
            write_datum(&mut tx, &node_slot(BID_PROFILE, index), node)?;
        }
    }
    tx.commit();
    Ok(doc)
}
